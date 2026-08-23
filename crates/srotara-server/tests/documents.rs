use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::Arc;

use futures_util::StreamExt;
use futures_util::future::try_join_all;
use serde_json::Value;
use srotara_api::v1 as api;
use srotara_api::v1::collection_service_client::CollectionServiceClient;
use srotara_api::v1::document_service_client::DocumentServiceClient;
use srotara_catalog as catalog;
use srotara_testkit::{TestServer, TestServerOptions};
use tempfile::tempdir;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_stream::iter;
use tokio_stream::wrappers::ReceiverStream;
use tonic::Code;

fn definition() -> catalog::CollectionDefinition {
    use catalog::{Cardinality as C, FieldDefinition as F, ValueType as T};
    let field = |name: &str, value_type: T, cardinality: C, nullable: bool| F {
        name: name.to_owned(),
        value_type,
        cardinality,
        key: false,
        index: None,
        nullable: Some(nullable),
        precision: None,
        scale: None,
    };
    let mut fields = vec![
        F {
            name: "id".to_owned(),
            value_type: T::String,
            cardinality: C::Scalar,
            key: true,
            index: None,
            nullable: Some(false),
            precision: None,
            scale: None,
        },
        field("title", T::String, C::Scalar, false),
        field("count", T::Int64, C::Scalar, false),
        field("ratio", T::Float64, C::Scalar, false),
        field("day", T::Date, C::Scalar, false),
        field("instant", T::Timestamp, C::Scalar, false),
        field("enabled", T::Boolean, C::Scalar, false),
        field("blob", T::Bytes, C::Scalar, false),
        field("tags", T::String, C::Array, false),
        field("numbers", T::Int64, C::Array, false),
        field("ratios", T::Float64, C::Array, false),
        field("days", T::Date, C::Array, false),
        field("instants", T::Timestamp, C::Array, false),
        field("flags", T::Boolean, C::Array, false),
        field("blobs", T::Bytes, C::Array, false),
        field("optional", T::String, C::Scalar, true),
    ];
    fields.push(F {
        name: "amount".to_owned(),
        value_type: T::Decimal,
        cardinality: C::Scalar,
        key: false,
        index: None,
        nullable: Some(false),
        precision: Some(38),
        scale: Some(4),
    });
    fields.push(F {
        name: "amounts".to_owned(),
        value_type: T::Decimal,
        cardinality: C::Array,
        key: false,
        index: None,
        nullable: Some(false),
        precision: Some(18),
        scale: Some(2),
    });
    catalog::CollectionDefinition {
        name: "Documents".to_owned(),
        schema_version: 1,
        expiration: catalog::ExpirationPolicy::default(),
        fields,
    }
}

fn document(id: &str, title: &str) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "id": id,
        "title": title,
        "count": -9223372036854775808_i64,
        "ratio": 1.25,
        "amount": "-123456789012345678901234567890.1234",
        "day": "1969-12-31",
        "instant": "2026-07-25T20:00:00.123456-05:00",
        "enabled": true,
        "blob": "AP8=",
        "tags": ["x", "x", "日本語"],
        "numbers": [-1, 0, 9223372036854775807_i64],
        "ratios": [],
        "amounts": ["0.00", "-1.20"],
        "days": ["1970-01-01", "9999-12-31"],
        "instants": ["1970-01-01T00:00:00Z"],
        "flags": [true, false, true],
        "blobs": ["", "AQI="]
    }))
    .expect("JSON")
}

fn typed_definition() -> catalog::CollectionDefinition {
    use catalog::{Cardinality as C, FieldDefinition as F, ValueType as T};
    catalog::CollectionDefinition {
        name: "TypedDocuments".to_owned(),
        schema_version: 1,
        expiration: catalog::ExpirationPolicy::default(),
        fields: vec![
            F {
                name: "id".to_owned(),
                value_type: T::Int64,
                cardinality: C::Scalar,
                key: true,
                index: None,
                nullable: Some(false),
                precision: None,
                scale: None,
            },
            F {
                name: "labels".to_owned(),
                value_type: T::String,
                cardinality: C::Array,
                key: false,
                index: None,
                nullable: Some(false),
                precision: None,
                scale: None,
            },
        ],
    }
}

fn json_input(bytes: Vec<u8>) -> Option<api::DocumentInput> {
    Some(api::DocumentInput {
        representation: Some(api::document_input::Representation::Json(bytes)),
    })
}

fn string_key(value: &str) -> Option<api::PrimaryKey> {
    Some(api::PrimaryKey {
        value: Some(api::primary_key::Value::StringValue(value.to_owned())),
    })
}

fn typed_field(name: &str, kind: api::field_value::Kind) -> api::TypedField {
    api::TypedField {
        name: name.to_owned(),
        value: Some(api::FieldValue { kind: Some(kind) }),
    }
}

fn int64_stream_open(collection: &str, field_id: u32) -> api::GetInt64FieldsRequest {
    api::GetInt64FieldsRequest {
        item: Some(api::get_int64_fields_request::Item::Open(
            api::GetInt64FieldsOpen {
                collection: collection.to_owned(),
                field_id,
            },
        )),
    }
}

fn int64_stream_lookup(sequence: u64, key: i64) -> api::GetInt64FieldsRequest {
    api::GetInt64FieldsRequest {
        item: Some(api::get_int64_fields_request::Item::Lookup(
            api::GetInt64FieldsLookup { sequence, key },
        )),
    }
}

async fn client(server: &TestServer) -> DocumentServiceClient<tonic::transport::Channel> {
    DocumentServiceClient::connect(server.endpoint())
        .await
        .expect("document client")
}

#[tokio::test]
async fn typed_grpc_documents_support_non_string_keys_and_arrays() {
    let data = tempdir().expect("persistent data");
    let options = TestServerOptions {
        data_dir: Some(data.path().to_path_buf()),
        collections: vec![typed_definition()],
        ..TestServerOptions::default()
    };
    let server = TestServer::start(options.clone()).await.expect("start");
    let mut documents = client(&server).await;
    let typed = api::TypedDocument {
        fields: vec![
            api::TypedField {
                name: "id".to_owned(),
                value: Some(api::FieldValue {
                    kind: Some(api::field_value::Kind::Int64Value(42)),
                }),
            },
            api::TypedField {
                name: "labels".to_owned(),
                value: Some(api::FieldValue {
                    kind: Some(api::field_value::Kind::StringArray(api::StringArray {
                        values: vec!["alpha".to_owned(), "beta".to_owned()],
                    })),
                }),
            },
        ],
    };
    documents
        .put_document(api::PutDocumentRequest {
            collection: "TypedDocuments".to_owned(),
            document: Some(api::DocumentInput {
                representation: Some(api::document_input::Representation::Typed(typed)),
            }),
            expiration: None,
        })
        .await
        .expect("typed put");
    let response = documents
        .get_document(api::GetDocumentRequest {
            collection: "TypedDocuments".to_owned(),
            key: Some(api::PrimaryKey {
                value: Some(api::primary_key::Value::Int64Value(42)),
            }),
            fields: Vec::new(),
            include_metadata: true,
            response_format: api::DocumentResponseFormat::Json.into(),
        })
        .await
        .expect("typed get")
        .into_inner();
    let json: Value = serde_json::from_slice(&response.document_json).expect("JSON");
    assert_eq!(
        json,
        serde_json::json!({"id": 42, "labels": ["alpha", "beta"]})
    );
    let typed = documents
        .get_document(api::GetDocumentRequest {
            collection: "TypedDocuments".to_owned(),
            key: Some(api::PrimaryKey {
                value: Some(api::primary_key::Value::Int64Value(42)),
            }),
            fields: vec!["labels".to_owned()],
            include_metadata: false,
            response_format: api::DocumentResponseFormat::Typed.into(),
        })
        .await
        .expect("typed response")
        .into_inner();
    assert!(typed.document_json.is_empty());
    assert!(typed.metadata.is_none());
    let fields = typed.typed_document.expect("typed document").fields;
    assert_eq!(fields.len(), 2, "projection includes the primary key");
    assert!(matches!(
        fields[0]
            .value
            .as_ref()
            .and_then(|value| value.kind.as_ref()),
        Some(api::field_value::Kind::Int64Value(42))
    ));
    assert!(matches!(
        fields[1].value.as_ref().and_then(|value| value.kind.as_ref()),
        Some(api::field_value::Kind::StringArray(values))
            if values.values == ["alpha", "beta"]
    ));
    let fast = documents
        .get_int64_field(api::GetInt64FieldRequest {
            collection: "TypedDocuments".to_owned(),
            key: 42,
            field_id: 0,
        })
        .await
        .expect("integer field fast path")
        .into_inner();
    assert_eq!(fast.key, 42);
    assert!(matches!(
        fast.value.and_then(|value| value.kind),
        Some(api::field_value::Kind::Int64Value(42))
    ));
    assert_eq!(
        documents
            .get_int64_field(api::GetInt64FieldRequest {
                collection: "TypedDocuments".to_owned(),
                key: 404,
                field_id: 0,
            })
            .await
            .expect_err("fast-path miss")
            .code(),
        Code::NotFound
    );
    assert_eq!(
        documents
            .get_int64_field(api::GetInt64FieldRequest {
                collection: "TypedDocuments".to_owned(),
                key: 42,
                field_id: u32::MAX,
            })
            .await
            .expect_err("invalid field ID")
            .code(),
        Code::InvalidArgument
    );

    let batch = documents
        .batch_get_documents(api::BatchGetDocumentsRequest {
            collection: "TypedDocuments".to_owned(),
            items: vec![
                api::BatchGetDocumentItem {
                    item_id: "hit".to_owned(),
                    key: Some(api::PrimaryKey {
                        value: Some(api::primary_key::Value::Int64Value(42)),
                    }),
                },
                api::BatchGetDocumentItem {
                    item_id: "miss".to_owned(),
                    key: Some(api::PrimaryKey {
                        value: Some(api::primary_key::Value::Int64Value(404)),
                    }),
                },
            ],
            fields: vec!["labels".to_owned()],
            include_metadata: false,
            response_format: api::DocumentResponseFormat::Typed.into(),
        })
        .await
        .expect("typed batch")
        .into_inner();
    let hit = batch.results[0].document.as_ref().expect("batch hit");
    assert!(hit.document_json.is_empty());
    assert!(hit.metadata.is_none());
    assert!(
        hit.request_id.is_empty(),
        "outer request ID is not repeated"
    );
    assert!(hit.typed_document.is_some());
    assert_eq!(
        batch.results[1].error.as_ref().expect("batch miss").code,
        api::ErrorCode::DocumentNotFound as i32
    );
    assert_eq!(
        documents
            .get_document(api::GetDocumentRequest {
                collection: "TypedDocuments".to_owned(),
                key: Some(api::PrimaryKey {
                    value: Some(api::primary_key::Value::Int64Value(42)),
                }),
                fields: Vec::new(),
                include_metadata: false,
                response_format: 99,
            })
            .await
            .expect_err("invalid response format")
            .code(),
        Code::InvalidArgument
    );
    server.shutdown().await.expect("shutdown");

    let restarted = TestServer::start(options).await.expect("restart");
    let mut documents = client(&restarted).await;
    let recovered = documents
        .get_document(api::GetDocumentRequest {
            collection: "TypedDocuments".to_owned(),
            key: Some(api::PrimaryKey {
                value: Some(api::primary_key::Value::Int64Value(42)),
            }),
            fields: Vec::new(),
            include_metadata: false,
            response_format: api::DocumentResponseFormat::Typed.into(),
        })
        .await
        .expect("typed response after restart")
        .into_inner();
    assert_eq!(
        recovered
            .typed_document
            .expect("typed document")
            .fields
            .len(),
        2
    );
    let recovered_fast = documents
        .get_int64_field(api::GetInt64FieldRequest {
            collection: "TypedDocuments".to_owned(),
            key: 42,
            field_id: 1,
        })
        .await
        .expect("fast path after restart")
        .into_inner();
    assert!(matches!(
        recovered_fast.value.and_then(|value| value.kind),
        Some(api::field_value::Kind::StringArray(values))
            if values.values == ["alpha", "beta"]
    ));
    restarted.shutdown().await.expect("restart shutdown");
}

#[tokio::test]
async fn int64_field_stream_correlates_errors_cancels_and_restarts() {
    let data = tempdir().expect("persistent data");
    let options = TestServerOptions {
        data_dir: Some(data.path().to_path_buf()),
        collections: vec![typed_definition()],
        ..TestServerOptions::default()
    };
    let server = TestServer::start(options.clone()).await.expect("start");
    let mut documents = client(&server).await;
    documents
        .put_document(api::PutDocumentRequest {
            collection: "TypedDocuments".to_owned(),
            document: Some(api::DocumentInput {
                representation: Some(api::document_input::Representation::Typed(
                    api::TypedDocument {
                        fields: vec![
                            typed_field("id", api::field_value::Kind::Int64Value(42)),
                            typed_field(
                                "labels",
                                api::field_value::Kind::StringArray(api::StringArray {
                                    values: vec!["alpha".to_owned(), "beta".to_owned()],
                                }),
                            ),
                        ],
                    },
                )),
            }),
            expiration: None,
        })
        .await
        .expect("typed put");

    let requests = vec![
        int64_stream_open("TypedDocuments", 0),
        int64_stream_lookup(10, 42),
        int64_stream_lookup(11, 404),
    ];
    let results = documents
        .get_int64_fields(iter(requests))
        .await
        .expect("open stream")
        .into_inner()
        .collect::<Vec<_>>()
        .await;
    assert_eq!(results.len(), 2);
    let by_sequence = results
        .iter()
        .map(|result| {
            let result = result.as_ref().expect("stream item");
            (result.sequence, result)
        })
        .collect::<BTreeMap<_, _>>();
    let hit = by_sequence.get(&10).expect("stream hit");
    assert_eq!((hit.sequence, hit.key), (10, 42));
    assert!(matches!(
        hit.value.as_ref().and_then(|value| value.kind.as_ref()),
        Some(api::field_value::Kind::Int64Value(42))
    ));
    let miss = by_sequence.get(&11).expect("stream miss");
    assert_eq!((miss.sequence, miss.key), (11, 404));
    assert_eq!(
        miss.error.as_ref().expect("typed miss").code,
        api::ErrorCode::DocumentNotFound as i32
    );

    let mut invalid = documents
        .get_int64_fields(iter([int64_stream_lookup(1, 42)]))
        .await
        .expect("response stream")
        .into_inner();
    assert_eq!(
        invalid
            .message()
            .await
            .expect_err("lookup before open")
            .code(),
        Code::InvalidArgument
    );

    let (sender, receiver) = mpsc::channel(2);
    sender
        .send(int64_stream_open("TypedDocuments", 1))
        .await
        .expect("send open");
    sender
        .send(int64_stream_lookup(12, 42))
        .await
        .expect("send lookup");
    let mut cancellable = documents
        .get_int64_fields(ReceiverStream::new(receiver))
        .await
        .expect("cancellable stream")
        .into_inner();
    let labels = cancellable
        .message()
        .await
        .expect("stream result")
        .expect("stream result");
    assert!(matches!(
        labels.value.and_then(|value| value.kind),
        Some(api::field_value::Kind::StringArray(values))
            if values.values == ["alpha", "beta"]
    ));
    drop(cancellable);
    drop(sender);
    documents
        .get_int64_field(api::GetInt64FieldRequest {
            collection: "TypedDocuments".to_owned(),
            key: 42,
            field_id: 0,
        })
        .await
        .expect("server remains stable after cancellation");
    server.shutdown().await.expect("shutdown");

    let restarted = TestServer::start(options).await.expect("restart");
    let mut documents = client(&restarted).await;
    let recovered = documents
        .get_int64_fields(iter([
            int64_stream_open("TypedDocuments", 0),
            int64_stream_lookup(13, 42),
        ]))
        .await
        .expect("recovered stream")
        .into_inner()
        .message()
        .await
        .expect("recovered response")
        .expect("recovered hit");
    assert!(matches!(
        recovered.value.and_then(|value| value.kind),
        Some(api::field_value::Kind::Int64Value(42))
    ));
    restarted.shutdown().await.expect("restart shutdown");
}

#[tokio::test]
async fn resp3_pipeline_uses_real_point_read_dispatcher_and_survives_restart() {
    let data = tempdir().expect("persistent data");
    let options = TestServerOptions {
        data_dir: Some(data.path().to_path_buf()),
        resp_listen: Some("127.0.0.1:0".to_owned()),
        collections: vec![typed_definition()],
        ..TestServerOptions::default()
    };
    let server = TestServer::start(options.clone()).await.expect("start");
    let mut documents = client(&server).await;
    documents
        .put_document(api::PutDocumentRequest {
            collection: "TypedDocuments".to_owned(),
            document: Some(api::DocumentInput {
                representation: Some(api::document_input::Representation::Typed(
                    api::TypedDocument {
                        fields: vec![
                            typed_field("id", api::field_value::Kind::Int64Value(42)),
                            typed_field(
                                "labels",
                                api::field_value::Kind::StringArray(api::StringArray {
                                    values: vec!["alpha".to_owned()],
                                }),
                            ),
                        ],
                    },
                )),
            }),
            expiration: None,
        })
        .await
        .expect("typed put");

    let resp_address = server
        .ready_state()
        .resp_address
        .as_deref()
        .expect("RESP3 ready address");
    let mut socket = TcpStream::connect(resp_address)
        .await
        .expect("RESP3 connect");
    let mut pipeline = Vec::new();
    for index in 0..64 {
        let key = if index % 2 == 0 {
            "TypedDocuments:42:0"
        } else {
            "TypedDocuments:404:0"
        };
        pipeline.extend_from_slice(&resp_command(&["GET", key]));
    }
    socket
        .write_all(&pipeline)
        .await
        .expect("write RESP3 pipeline");
    let mut reader = BufReader::new(socket);
    let mut line = String::new();
    for index in 0..64 {
        line.clear();
        reader
            .read_line(&mut line)
            .await
            .expect("read RESP3 result");
        assert_eq!(line, if index % 2 == 0 { ":42\r\n" } else { "_\r\n" });
    }
    reader
        .get_mut()
        .write_all(&resp_command(&["HGET", "TypedDocuments:42", "0"]))
        .await
        .expect("write HGET");
    line.clear();
    reader.read_line(&mut line).await.expect("read HGET");
    assert_eq!(line, ":42\r\n");

    let endpoint = server.endpoint();
    let status = CollectionServiceClient::connect(endpoint)
        .await
        .expect("collection client")
        .get_storage_status(api::GetStorageStatusRequest {})
        .await
        .expect("storage status")
        .into_inner()
        .engine_performance
        .expect("performance metrics");
    assert!(status.point_read_items >= 65);
    assert!(status.point_read_batches > 0);
    assert!(status.point_read_largest_batch > 0);
    assert_eq!(status.point_read_rejected, 0);
    drop(reader);
    server.shutdown().await.expect("shutdown");

    let restarted = TestServer::start(options).await.expect("restart");
    let address = restarted
        .ready_state()
        .resp_address
        .as_deref()
        .expect("restarted RESP3 address");
    let mut socket = TcpStream::connect(address).await.expect("reconnect RESP3");
    socket
        .write_all(&resp_command(&[
            "SROTARA.GETINT64",
            "TypedDocuments",
            "42",
            "0",
        ]))
        .await
        .expect("write native command");
    let mut reader = BufReader::new(socket);
    line.clear();
    reader
        .read_line(&mut line)
        .await
        .expect("read recovered value");
    assert_eq!(line, ":42\r\n");
    drop(reader);
    restarted.shutdown().await.expect("restart shutdown");
}

fn resp_command(arguments: &[&str]) -> Vec<u8> {
    let mut command = format!("*{}\r\n", arguments.len()).into_bytes();
    for argument in arguments {
        command.extend_from_slice(format!("${}\r\n", argument.len()).as_bytes());
        command.extend_from_slice(argument.as_bytes());
        command.extend_from_slice(b"\r\n");
    }
    command
}

#[tokio::test]
async fn real_server_seals_reads_and_restarts_across_immutable_generations() {
    let data = tempdir().expect("persistent data");
    let options = TestServerOptions {
        data_dir: Some(data.path().to_path_buf()),
        collections: vec![definition()],
        recovery_log_bytes: 64 * 1024,
        primary_delta_bytes: 64 * 1024,
        ..TestServerOptions::default()
    };
    let server = TestServer::start(options.clone()).await.expect("start");
    let mut documents = client(&server).await;
    for index in 0..180 {
        documents
            .put_document(api::PutDocumentRequest {
                collection: "Documents".to_owned(),
                document: json_input(document(
                    &format!("sealed-{index:04}"),
                    &format!("{}-{index}", "x".repeat(256)),
                )),
                expiration: None,
            })
            .await
            .expect("put across seal");
    }
    let replacement = documents
        .put_document(api::PutDocumentRequest {
            collection: "Documents".to_owned(),
            document: json_input(document("sealed-0000", "replacement")),
            expiration: None,
        })
        .await
        .expect("replace sealed key")
        .into_inner();
    assert_eq!(replacement.metadata.expect("metadata").document_id, 1);
    server.shutdown().await.expect("shutdown");

    let restarted = TestServer::start(options).await.expect("restart");
    let mut documents = client(&restarted).await;
    for index in [0, 1, 89, 179] {
        let response = documents
            .get_document(api::GetDocumentRequest {
                collection: "Documents".to_owned(),
                key: string_key(&format!("sealed-{index:04}")),
                fields: Vec::new(),
                include_metadata: true,
                response_format: api::DocumentResponseFormat::Json.into(),
            })
            .await
            .expect("read sealed")
            .into_inner();
        assert_eq!(
            response.metadata.expect("metadata").document_version,
            if index == 0 { 2 } else { 1 }
        );
    }
    restarted.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn grpc_crud_round_trips_every_type_array_projection_and_restart() {
    let data = tempdir().expect("persistent data");
    let options = TestServerOptions {
        data_dir: Some(data.path().to_path_buf()),
        collections: vec![definition()],
        ..TestServerOptions::default()
    };
    let server = TestServer::start(options.clone()).await.expect("start");
    let mut documents = client(&server).await;

    let inserted = documents
        .put_document(api::PutDocumentRequest {
            collection: "Documents".to_owned(),
            document: json_input(document("record-a", "first")),
            expiration: None,
        })
        .await
        .expect("insert")
        .into_inner();
    let inserted_metadata = inserted.metadata.expect("metadata");
    assert_eq!(inserted_metadata.document_id, 1);
    assert_eq!(inserted_metadata.document_version, 1);
    assert!(!inserted_metadata.replaced);

    let stored: Value = serde_json::from_slice(&inserted.document_json).expect("stored JSON");
    assert_eq!(stored["optional"], Value::Null);
    assert_eq!(stored["tags"], serde_json::json!(["x", "x", "日本語"]));
    assert_eq!(stored["amount"], "-123456789012345678901234567890.1234");
    assert_eq!(stored["instant"], "2026-07-26T01:00:00.123456Z");
    assert_eq!(stored["blob"], "AP8=");

    let replaced = documents
        .put_document(api::PutDocumentRequest {
            collection: "Documents".to_owned(),
            document: json_input(document("record-a", "second")),
            expiration: None,
        })
        .await
        .expect("replace")
        .into_inner()
        .metadata
        .expect("metadata");
    assert_eq!(replaced.document_id, inserted_metadata.document_id);
    assert_eq!(replaced.document_version, 2);
    assert!(replaced.replaced);

    let projected: Value = serde_json::from_slice(
        &documents
            .get_document(api::GetDocumentRequest {
                collection: "Documents".to_owned(),
                key: string_key("record-a"),
                fields: vec!["title".to_owned()],
                include_metadata: true,
                response_format: api::DocumentResponseFormat::Json.into(),
            })
            .await
            .expect("projected get")
            .into_inner()
            .document_json,
    )
    .expect("projected JSON");
    assert_eq!(
        projected,
        serde_json::json!({"id":"record-a","title":"second"})
    );

    let batch = documents
        .batch_get_documents(api::BatchGetDocumentsRequest {
            collection: "Documents".to_owned(),
            items: vec![
                api::BatchGetDocumentItem {
                    item_id: "hit".to_owned(),
                    key: string_key("record-a"),
                },
                api::BatchGetDocumentItem {
                    item_id: "miss".to_owned(),
                    key: string_key("missing"),
                },
            ],
            fields: Vec::new(),
            include_metadata: true,
            response_format: api::DocumentResponseFormat::Json.into(),
        })
        .await
        .expect("batch")
        .into_inner();
    assert!(batch.results[0].document.is_some());
    assert_eq!(
        batch.results[1].error.as_ref().expect("miss error").code,
        api::ErrorCode::DocumentNotFound as i32
    );

    server.shutdown().await.expect("shutdown");
    let server = TestServer::start(options).await.expect("restart");
    let mut documents = client(&server).await;
    let recovered = documents
        .get_document(api::GetDocumentRequest {
            collection: "Documents".to_owned(),
            key: string_key("record-a"),
            fields: Vec::new(),
            include_metadata: true,
            response_format: api::DocumentResponseFormat::Json.into(),
        })
        .await
        .expect("recovered")
        .into_inner();
    assert_eq!(
        recovered
            .metadata
            .as_ref()
            .expect("metadata")
            .document_version,
        2
    );
    assert!(
        documents
            .delete_document(api::DeleteDocumentRequest {
                collection: "Documents".to_owned(),
                key: string_key("record-a"),
            })
            .await
            .expect("delete")
            .into_inner()
            .deleted
    );
    assert_eq!(
        documents
            .get_document(api::GetDocumentRequest {
                collection: "Documents".to_owned(),
                key: string_key("record-a"),
                fields: Vec::new(),
                include_metadata: false,
                response_format: api::DocumentResponseFormat::Json.into(),
            })
            .await
            .expect_err("deleted")
            .code(),
        Code::NotFound
    );
    server.shutdown().await.expect("cleanup shutdown");
}

#[tokio::test]
async fn bulk_stream_mixed_results_duplicate_ids_and_parallel_isolation() {
    let server = TestServer::start(TestServerOptions {
        collections: vec![definition()],
        ..TestServerOptions::default()
    })
    .await
    .expect("start");
    let mut documents = client(&server).await;
    let items = vec![
        api::PutDocumentItem {
            item_id: "valid-1".to_owned(),
            collection: "Documents".to_owned(),
            document: json_input(document("bulk-1", "one")),
            expiration: None,
        },
        api::PutDocumentItem {
            item_id: "invalid".to_owned(),
            collection: "Documents".to_owned(),
            document: json_input(br#"{"id":"bad"}"#.to_vec()),
            expiration: None,
        },
        api::PutDocumentItem {
            item_id: "valid-1".to_owned(),
            collection: "Documents".to_owned(),
            document: json_input(document("bulk-2", "two")),
            expiration: None,
        },
    ];
    let results = documents
        .put_documents(iter(items))
        .await
        .expect("stream")
        .into_inner()
        .collect::<Vec<_>>()
        .await;
    assert_eq!(results.len(), 3);
    assert!(results[0].as_ref().expect("first").document.is_some());
    assert_eq!(
        results[1]
            .as_ref()
            .expect("second")
            .error
            .as_ref()
            .expect("schema error")
            .code,
        api::ErrorCode::SchemaViolation as i32
    );
    assert_eq!(
        results[2]
            .as_ref()
            .expect("third")
            .error
            .as_ref()
            .expect("duplicate error")
            .code,
        api::ErrorCode::DuplicateItemId as i32
    );

    let endpoint = Arc::new(server.endpoint());
    let writes = (0..32).map(|number| {
        let endpoint = Arc::clone(&endpoint);
        async move {
            let mut client = DocumentServiceClient::connect(endpoint.as_str().to_owned())
                .await
                .map_err(|error| error.to_string())?;
            let key = format!("parallel-{number}");
            client
                .put_document(api::PutDocumentRequest {
                    collection: "Documents".to_owned(),
                    document: json_input(document(&key, "parallel")),
                    expiration: None,
                })
                .await
                .map_err(|error| error.to_string())?;
            Ok::<_, String>(key)
        }
    });
    let keys = try_join_all(writes).await.expect("parallel writes");
    for key in keys.into_iter().chain(["bulk-1".to_owned()]) {
        documents
            .delete_document(api::DeleteDocumentRequest {
                collection: "Documents".to_owned(),
                key: string_key(&key),
            })
            .await
            .expect("cleanup");
    }
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn crash_after_complete_frame_recovers_a_valid_cache_prefix() {
    let data = tempdir().expect("persistent data");
    let mut environment = BTreeMap::new();
    environment.insert(
        "SROTARA_FAULT_INJECT".to_owned(),
        "after_frame_publish".to_owned(),
    );
    let mut server = TestServer::start(TestServerOptions {
        data_dir: Some(data.path().to_path_buf()),
        collections: vec![definition()],
        environment,
        ..TestServerOptions::default()
    })
    .await
    .expect("start");
    let mut documents = client(&server).await;
    let _ = documents
        .put_document(api::PutDocumentRequest {
            collection: "Documents".to_owned(),
            document: json_input(document("crash-key", "crash")),
            expiration: None,
        })
        .await;
    let status = loop {
        if let Some(status) = server.try_wait().expect("status") {
            break status;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    };
    assert!(!status.success());

    let server = TestServer::start(TestServerOptions {
        data_dir: Some(data.path().to_path_buf()),
        collections: vec![definition()],
        ..TestServerOptions::default()
    })
    .await
    .expect("restart");
    let mut documents = client(&server).await;
    let recovered = documents
        .get_document(api::GetDocumentRequest {
            collection: "Documents".to_owned(),
            key: string_key("crash-key"),
            fields: Vec::new(),
            include_metadata: true,
            response_format: api::DocumentResponseFormat::Json.into(),
        })
        .await;
    if recovered.is_ok() {
        documents
            .delete_document(api::DeleteDocumentRequest {
                collection: "Documents".to_owned(),
                key: string_key("crash-key"),
            })
            .await
            .expect("cleanup recovered write");
    } else {
        assert_eq!(recovered.expect_err("lost suffix").code(), Code::NotFound);
    }
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn interior_recovery_corruption_fails_collection_startup_closed() {
    let data = tempdir().expect("persistent data");
    let options = TestServerOptions {
        data_dir: Some(data.path().to_path_buf()),
        collections: vec![definition()],
        ..TestServerOptions::default()
    };
    let server = TestServer::start(options.clone()).await.expect("start");
    let mut documents = client(&server).await;
    for number in 0..2 {
        documents
            .put_document(api::PutDocumentRequest {
                collection: "Documents".to_owned(),
                document: json_input(document(&format!("corrupt-{number}"), "value")),
                expiration: None,
            })
            .await
            .expect("put");
    }
    server.shutdown().await.expect("shutdown");

    let collection_directory = std::fs::read_dir(data.path().join("collections"))
        .expect("collections")
        .next()
        .expect("collection entry")
        .expect("entry")
        .path();
    let recovery = collection_directory
        .join("documents")
        .join("recovery-g00000000000000000001.srt");
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(recovery)
        .expect("recovery file");
    file.seek(SeekFrom::Start(200)).expect("seek");
    let mut byte = [0_u8; 1];
    file.read_exact(&mut byte).expect("read");
    byte[0] ^= 0x80;
    file.seek(SeekFrom::Start(200)).expect("seek");
    file.write_all(&byte).expect("corrupt");
    file.sync_all().expect("sync");

    assert!(TestServer::start(options).await.is_err());
}
