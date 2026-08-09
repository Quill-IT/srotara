use std::collections::BTreeMap;
use std::io;
use std::sync::Arc;

use srotara_api::v1 as api;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch};
use tokio::task::JoinSet;
use tracing::{info, warn};

use crate::config::RespConfig;
use crate::service::ServiceState;

const MAX_ARGUMENTS: usize = 16;

pub(crate) async fn serve(
    listener: TcpListener,
    state: ServiceState,
    config: RespConfig,
    mut shutdown: watch::Receiver<bool>,
) -> io::Result<()> {
    let connections = Arc::new(Semaphore::new(config.max_connections));
    let mut tasks = JoinSet::new();
    loop {
        let permit = tokio::select! {
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
                continue;
            }
            permit = Arc::clone(&connections).acquire_owned() => permit.map_err(|_| {
                io::Error::other("RESP3 connection admission closed")
            })?,
        };
        let (socket, peer) = tokio::select! {
            changed = shutdown.changed() => {
                drop(permit);
                if changed.is_err() || *shutdown.borrow() {
                    break;
                }
                continue;
            }
            accepted = listener.accept() => accepted?,
        };
        let connection_state = state.clone();
        let connection_config = config.clone();
        tasks.spawn(async move {
            if let Err(error) = handle_connection(socket, connection_state, connection_config).await
            {
                warn!(%peer, %error, "resp_connection_failed");
            }
            drop(permit);
        });
        while tasks.try_join_next().is_some() {}
    }
    tasks.abort_all();
    while tasks.join_next().await.is_some() {}
    Ok(())
}

struct ConnectionOutput {
    sequence: u64,
    bytes: Vec<u8>,
    _permit: OwnedSemaphorePermit,
}

async fn handle_connection(
    socket: TcpStream,
    state: ServiceState,
    config: RespConfig,
) -> io::Result<()> {
    socket.set_nodelay(true)?;
    let (reader, mut writer) = socket.into_split();
    let mut reader = BufReader::new(reader);
    let pipeline = Arc::new(Semaphore::new(config.max_pipeline_depth));
    let (output, mut responses) = mpsc::channel::<ConnectionOutput>(config.max_pipeline_depth);
    let writer_task = tokio::spawn(async move {
        let mut next = 0_u64;
        let mut pending = BTreeMap::new();
        while let Some(response) = responses.recv().await {
            pending.insert(response.sequence, response);
            while let Some(response) = pending.remove(&next) {
                writer.write_all(&response.bytes).await?;
                next = next.saturating_add(1);
            }
        }
        writer.shutdown().await
    });

    let request_id: Arc<str> = Arc::from(format!("resp-{}", uuid::Uuid::new_v4().simple()));
    let mut sequence = 0_u64;
    loop {
        let command = match read_command(&mut reader, config.max_command_bytes).await {
            Ok(Some(command)) => command,
            Ok(None) => break,
            Err(error) => {
                let permit = Arc::clone(&pipeline)
                    .acquire_owned()
                    .await
                    .map_err(|_| io::Error::other("RESP3 pipeline admission closed"))?;
                let _ = output
                    .send(ConnectionOutput {
                        sequence,
                        bytes: error_response(&error.to_string()),
                        _permit: permit,
                    })
                    .await;
                break;
            }
        };
        let permit = Arc::clone(&pipeline)
            .acquire_owned()
            .await
            .map_err(|_| io::Error::other("RESP3 pipeline admission closed"))?;
        let command_state = state.clone();
        let command_output = output.clone();
        let command_request_id = Arc::clone(&request_id);
        let command_sequence = sequence;
        tokio::spawn(async move {
            let bytes = execute(command_state, command, command_sequence, command_request_id).await;
            let _ = command_output
                .send(ConnectionOutput {
                    sequence: command_sequence,
                    bytes,
                    _permit: permit,
                })
                .await;
        });
        sequence = sequence.saturating_add(1);
    }
    drop(output);
    writer_task
        .await
        .map_err(|error| io::Error::other(format!("RESP3 writer task failed: {error}")))??;
    info!(commands = sequence, "resp_connection_completed");
    Ok(())
}

async fn execute(
    state: ServiceState,
    arguments: Vec<Vec<u8>>,
    sequence: u64,
    request_id: Arc<str>,
) -> Vec<u8> {
    let Some(command) = arguments.first() else {
        return error_response("empty command");
    };
    if command.eq_ignore_ascii_case(b"PING") {
        return match arguments.as_slice() {
            [_] => b"+PONG\r\n".to_vec(),
            [_, message] => bulk_response(message),
            _ => error_response("wrong number of arguments for PING"),
        };
    }
    if command.eq_ignore_ascii_case(b"HELLO") {
        return match arguments.as_slice() {
            [_, version] if version == b"3" => {
                b"%3\r\n$6\r\nserver\r\n$7\r\nsrotara\r\n$5\r\nproto\r\n:3\r\n$7\r\nversion\r\n$5\r\n0.1.0\r\n".to_vec()
            }
            _ => error_response("only HELLO 3 is supported"),
        };
    }
    let parsed = if command.eq_ignore_ascii_case(b"GET") {
        parse_get(&arguments)
    } else if command.eq_ignore_ascii_case(b"HGET") {
        parse_hget(&arguments)
    } else if command.eq_ignore_ascii_case(b"SROTARA.GETINT64") {
        parse_native_get(&arguments)
    } else {
        return error_response("unsupported command");
    };
    let (collection, key, field_id) = match parsed {
        Ok(parsed) => parsed,
        Err(error) => return error_response(error),
    };
    match state
        .dispatch_int64_point_read(Arc::from(collection), key, field_id, sequence, request_id)
        .await
    {
        Ok(response) => encode_point_read(response),
        Err(status) => error_response(status.message()),
    }
}

fn parse_get(arguments: &[Vec<u8>]) -> Result<(String, i64, u16), &'static str> {
    let [_, encoded] = arguments else {
        return Err("GET expects collection:key:field_id");
    };
    let encoded = std::str::from_utf8(encoded).map_err(|_| "GET key must be UTF-8")?;
    let (prefix, field) = encoded
        .rsplit_once(':')
        .ok_or("GET expects collection:key:field_id")?;
    let (collection, key) = prefix
        .rsplit_once(':')
        .ok_or("GET expects collection:key:field_id")?;
    parse_parts(collection, key, field)
}

fn parse_hget(arguments: &[Vec<u8>]) -> Result<(String, i64, u16), &'static str> {
    let [_, encoded, field] = arguments else {
        return Err("HGET expects collection:key and field_id");
    };
    let encoded = std::str::from_utf8(encoded).map_err(|_| "HGET key must be UTF-8")?;
    let (collection, key) = encoded
        .rsplit_once(':')
        .ok_or("HGET expects collection:key and field_id")?;
    let field = std::str::from_utf8(field).map_err(|_| "field ID must be UTF-8")?;
    parse_parts(collection, key, field)
}

fn parse_native_get(arguments: &[Vec<u8>]) -> Result<(String, i64, u16), &'static str> {
    let [_, collection, key, field] = arguments else {
        return Err("SROTARA.GETINT64 expects collection, key, and field_id");
    };
    let collection = std::str::from_utf8(collection).map_err(|_| "collection must be UTF-8")?;
    let key = std::str::from_utf8(key).map_err(|_| "integer key must be UTF-8")?;
    let field = std::str::from_utf8(field).map_err(|_| "field ID must be UTF-8")?;
    parse_parts(collection, key, field)
}

fn parse_parts(
    collection: &str,
    key: &str,
    field: &str,
) -> Result<(String, i64, u16), &'static str> {
    if collection.is_empty() {
        return Err("collection is required");
    }
    let key = key.parse().map_err(|_| "integer key is invalid")?;
    let field = field.parse().map_err(|_| "field ID is invalid")?;
    Ok((collection.to_owned(), key, field))
}

fn encode_point_read(response: api::GetInt64FieldsResponse) -> Vec<u8> {
    if let Some(error) = response.error {
        if api::ErrorCode::try_from(error.code).ok() == Some(api::ErrorCode::DocumentNotFound) {
            return b"_\r\n".to_vec();
        }
        return error_response(&error.reason);
    }
    match response.value.and_then(|value| value.kind) {
        Some(api::field_value::Kind::Int64Value(value)) => format!(":{value}\r\n").into_bytes(),
        Some(api::field_value::Kind::StringValue(value)) => bulk_response(value.as_bytes()),
        Some(api::field_value::Kind::BytesValue(value)) => bulk_response(&value),
        Some(api::field_value::Kind::BooleanValue(value)) => {
            if value {
                b"#t\r\n".to_vec()
            } else {
                b"#f\r\n".to_vec()
            }
        }
        _ => b"_\r\n".to_vec(),
    }
}

fn bulk_response(value: &[u8]) -> Vec<u8> {
    let mut response = format!("${}\r\n", value.len()).into_bytes();
    response.extend_from_slice(value);
    response.extend_from_slice(b"\r\n");
    response
}

fn error_response(message: &str) -> Vec<u8> {
    let safe = message
        .bytes()
        .map(|byte| {
            if matches!(byte, b'\r' | b'\n') {
                b' '
            } else {
                byte
            }
        })
        .collect::<Vec<_>>();
    let mut response = b"-ERR ".to_vec();
    response.extend_from_slice(&safe);
    response.extend_from_slice(b"\r\n");
    response
}

async fn read_command<R>(
    reader: &mut BufReader<R>,
    max_command_bytes: usize,
) -> io::Result<Option<Vec<Vec<u8>>>>
where
    R: tokio::io::AsyncRead + Unpin,
{
    let Some(header) = read_line(reader, max_command_bytes).await? else {
        return Ok(None);
    };
    let count = parse_length(&header, b'*')?;
    if count == 0 || count > MAX_ARGUMENTS {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "RESP3 argument count is out of range",
        ));
    }
    let mut used = header.len().saturating_add(2);
    let mut arguments = Vec::with_capacity(count);
    for _ in 0..count {
        let length_line = read_line(reader, max_command_bytes.saturating_sub(used))
            .await?
            .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
        used = used.saturating_add(length_line.len()).saturating_add(2);
        let length = parse_length(&length_line, b'$')?;
        if length > max_command_bytes.saturating_sub(used).saturating_sub(2) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "RESP3 command exceeds configured byte limit",
            ));
        }
        let mut value = vec![0_u8; length];
        reader.read_exact(&mut value).await?;
        let mut terminator = [0_u8; 2];
        reader.read_exact(&mut terminator).await?;
        if terminator != *b"\r\n" {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "RESP3 bulk string lacks CRLF terminator",
            ));
        }
        used = used.saturating_add(length).saturating_add(2);
        arguments.push(value);
    }
    Ok(Some(arguments))
}

async fn read_line<R>(reader: &mut BufReader<R>, limit: usize) -> io::Result<Option<Vec<u8>>>
where
    R: tokio::io::AsyncRead + Unpin,
{
    let mut line = Vec::new();
    loop {
        let available = reader.fill_buf().await?;
        if available.is_empty() {
            if line.is_empty() {
                return Ok(None);
            }
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
        }
        let take = available
            .iter()
            .position(|byte| *byte == b'\n')
            .map_or(available.len(), |position| position.saturating_add(1));
        if take > limit.saturating_sub(line.len()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid or oversized RESP3 line",
            ));
        }
        let complete = available.get(take.saturating_sub(1)) == Some(&b'\n');
        line.extend_from_slice(&available[..take]);
        reader.consume(take);
        if complete {
            break;
        }
    }
    if !line.ends_with(b"\r\n") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid or oversized RESP3 line",
        ));
    }
    line.truncate(line.len() - 2);
    Ok(Some(line))
}

fn parse_length(line: &[u8], marker: u8) -> io::Result<usize> {
    let Some((&actual, digits)) = line.split_first() else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "empty RESP3 frame",
        ));
    };
    if actual != marker {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unexpected RESP3 frame type",
        ));
    }
    std::str::from_utf8(digits)
        .ok()
        .and_then(|value| value.parse().ok())
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid RESP3 length"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn parses_bounded_array_command() {
        let bytes = b"*2\r\n$3\r\nGET\r\n$6\r\nc:12:3\r\n";
        let mut reader = BufReader::new(&bytes[..]);
        let command = read_command(&mut reader, 128)
            .await
            .expect("valid command")
            .expect("one command");
        assert_eq!(command, vec![b"GET".to_vec(), b"c:12:3".to_vec()]);
    }

    #[tokio::test]
    async fn rejects_a_line_before_allocating_beyond_the_limit() {
        let bytes = b"*222222222222222222222222222222222222222222222222222222222222\r\n";
        let mut reader = BufReader::new(&bytes[..]);
        let error = read_command(&mut reader, 32)
            .await
            .expect_err("oversized line");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn parses_supported_key_shapes() {
        assert_eq!(
            parse_get(&[b"GET".to_vec(), b"items:42:3".to_vec()]),
            Ok(("items".to_owned(), 42, 3))
        );
        assert_eq!(
            parse_hget(&[b"HGET".to_vec(), b"items:42".to_vec(), b"3".to_vec()]),
            Ok(("items".to_owned(), 42, 3))
        );
    }
}
