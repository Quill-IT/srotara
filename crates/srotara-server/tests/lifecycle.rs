use std::fs::File;
use std::process::Stdio;
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::try_join_all;
use http_body_util::{BodyExt, Full};
use hyper::Request as HttpRequest;
use hyper_util::rt::{TokioExecutor, TokioIo};
use srotara_api::v1::document_service_client::DocumentServiceClient;
use srotara_api::v1::lifecycle_service_client::LifecycleServiceClient;
use srotara_api::v1::{GetServerInfoRequest, HealthRequest, PutDocumentRequest};
use srotara_testkit::{TestServer, TestServerOptions, server_binary, write_config};
use tempfile::tempdir;
use tokio::net::TcpStream;
use tokio::process::Command;
use tonic::{Code, Request};

#[tokio::test]
async fn starts_reports_version_and_shuts_down_cleanly() {
    let server = TestServer::start(TestServerOptions::default())
        .await
        .expect("server starts");
    let mut client = server.lifecycle_client().await.expect("client connects");

    let request_id = "phase0-version-test";
    let mut request = Request::new(GetServerInfoRequest {});
    request
        .metadata_mut()
        .insert("x-request-id", request_id.parse().expect("valid metadata"));
    let response = client
        .get_server_info(request)
        .await
        .expect("server info succeeds");
    assert_eq!(
        response
            .metadata()
            .get("x-request-id")
            .expect("request id response metadata"),
        request_id
    );
    let info = response.into_inner();
    assert_eq!(info.product, "srotara");
    assert_eq!(info.api_version, 1);
    assert_eq!(info.storage_format_version, 1);
    assert_eq!(info.request_id, request_id);
    assert_eq!(info.node_id, server.ready_state().node_id);
    assert!(
        info.capabilities
            .iter()
            .any(|value| value == "lifecycle-v1")
    );

    let live = client
        .liveness(HealthRequest {})
        .await
        .expect("liveness succeeds")
        .into_inner();
    assert!(live.serving);

    let ready = client
        .readiness(HealthRequest {})
        .await
        .expect("readiness succeeds")
        .into_inner();
    assert!(ready.serving);

    let channel = tonic::transport::Endpoint::from_shared(server.endpoint())
        .expect("valid endpoint")
        .connect()
        .await
        .expect("connect health client");
    let mut standard_health = tonic_health::pb::health_client::HealthClient::new(channel);
    let standard = standard_health
        .check(tonic_health::pb::HealthCheckRequest {
            service: "srotara.v1.LifecycleService".to_owned(),
        })
        .await
        .expect("standard gRPC health succeeds")
        .into_inner();
    assert_eq!(
        standard.status,
        tonic_health::pb::health_check_response::ServingStatus::Serving as i32
    );

    server.shutdown().await.expect("clean shutdown");
}

#[tokio::test]
async fn parallel_servers_use_unique_ports_and_directories() {
    let starts = (0..8).map(|_| TestServer::start(TestServerOptions::default()));
    let servers = try_join_all(starts).await.expect("parallel servers start");

    let mut addresses = servers
        .iter()
        .map(|server| server.address().to_owned())
        .collect::<Vec<_>>();
    addresses.sort_unstable();
    addresses.dedup();
    assert_eq!(addresses.len(), servers.len());

    let mut directories = servers
        .iter()
        .map(|server| server.data_dir().to_path_buf())
        .collect::<Vec<_>>();
    directories.sort_unstable();
    directories.dedup();
    assert_eq!(directories.len(), servers.len());

    try_join_all(servers.into_iter().map(TestServer::shutdown))
        .await
        .expect("parallel servers stop");
}

#[tokio::test]
async fn rejects_invalid_and_unsupported_configuration() {
    for contents in ["config_version: 999\n", "config_version: [not-a-number]\n"] {
        let temporary = tempdir().expect("temporary directory");
        let config = temporary.path().join("invalid.yaml");
        std::fs::write(&config, contents).expect("write invalid config");
        let output = Command::new(server_binary())
            .arg("--config")
            .arg(config)
            .output()
            .await
            .expect("server process runs");
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains("server_startup_failed"));
    }
}

#[tokio::test]
async fn refuses_second_owner_of_same_data_directory() {
    let first = TestServer::start(TestServerOptions::default())
        .await
        .expect("first server starts");
    let temporary = tempdir().expect("temporary directory");
    let config = temporary.path().join("second.yaml");
    let ready = temporary.path().join("second-ready.json");
    let options = TestServerOptions {
        data_dir: Some(first.data_dir().to_path_buf()),
        ..TestServerOptions::default()
    };
    write_config(&config, &ready, first.data_dir(), &options).expect("write second config");

    let output = Command::new(server_binary())
        .arg("--config")
        .arg(config)
        .output()
        .await
        .expect("second server exits");
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stderr.contains("data directory is already locked by another server")
            || stdout.contains("data directory is already locked by another server"),
        "expected lock error; stdout={stdout}; stderr={stderr}"
    );

    first.shutdown().await.expect("first server shuts down");
}

#[tokio::test]
async fn permits_loopback_plaintext_and_rejects_remote_plaintext() {
    let loopback = TestServer::start(TestServerOptions::default())
        .await
        .expect("loopback development server starts");
    loopback.shutdown().await.expect("loopback server stops");

    let temporary = tempdir().expect("temporary directory");
    let config = temporary.path().join("remote.yaml");
    let ready = temporary.path().join("remote-ready.json");
    let data = temporary.path().join("data");
    let options = TestServerOptions {
        listen: "0.0.0.0:0".to_owned(),
        ..TestServerOptions::default()
    };
    write_config(&config, &ready, &data, &options).expect("write remote config");
    let output = Command::new(server_binary())
        .arg("--config")
        .arg(config)
        .output()
        .await
        .expect("remote server exits");
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("loopback"));
}

#[tokio::test]
async fn enforces_message_size_and_returns_typed_document_error() {
    let server = TestServer::start(TestServerOptions {
        max_decoding_message_bytes: 1_024,
        ..TestServerOptions::default()
    })
    .await
    .expect("server starts");

    let channel = tonic::transport::Endpoint::from_shared(server.endpoint())
        .expect("valid endpoint")
        .connect()
        .await
        .expect("connect");
    let mut documents = DocumentServiceClient::new(channel);

    let placeholder = documents
        .put_document(PutDocumentRequest {
            collection: "not-created".to_owned(),
            document: Some(srotara_api::v1::DocumentInput {
                representation: Some(srotara_api::v1::document_input::Representation::Json(
                    b"{}".to_vec(),
                )),
            }),
            expiration: None,
        })
        .await
        .expect_err("missing collection fails");
    assert_eq!(placeholder.code(), Code::NotFound);
    let detail = <srotara_api::v1::ErrorDetail as prost::Message>::decode(placeholder.details())
        .expect("typed error detail");
    assert_eq!(
        detail.code,
        srotara_api::v1::ErrorCode::CollectionNotFound as i32
    );
    assert!(!detail.request_id.is_empty());

    let oversized = documents
        .put_document(PutDocumentRequest {
            collection: "oversized".to_owned(),
            document: Some(srotara_api::v1::DocumentInput {
                representation: Some(srotara_api::v1::document_input::Representation::Json(
                    vec![0_u8; 2_048],
                )),
            }),
            expiration: None,
        })
        .await
        .expect_err("oversized request fails");
    assert_eq!(oversized.code(), Code::OutOfRange);

    server.shutdown().await.expect("server stops");
}

#[tokio::test]
async fn client_deadline_and_cancellation_do_not_destabilize_server() {
    let server = TestServer::start(TestServerOptions::default())
        .await
        .expect("server starts");
    let channel = tonic::transport::Endpoint::from_shared(server.endpoint())
        .expect("valid endpoint")
        .connect()
        .await
        .expect("connect");
    let mut client = LifecycleServiceClient::new(channel);

    let mut expired = Request::new(GetServerInfoRequest {});
    expired.set_timeout(Duration::from_nanos(1));
    let error = client
        .get_server_info(expired)
        .await
        .expect_err("expired deadline fails");
    assert!(matches!(
        error.code(),
        Code::Cancelled | Code::DeadlineExceeded
    ));

    let mut cancelled_client = client.clone();
    let task = tokio::spawn(async move {
        let _ = cancelled_client
            .get_server_info(GetServerInfoRequest {})
            .await;
    });
    task.abort();
    let _ = task.await;

    assert!(
        client
            .readiness(HealthRequest {})
            .await
            .expect("server remains ready")
            .into_inner()
            .serving
    );
    server.shutdown().await.expect("server stops");
}

#[tokio::test]
async fn malformed_protobuf_fails_safely_and_server_remains_ready() {
    let server = TestServer::start(TestServerOptions::default())
        .await
        .expect("server starts");
    let stream = TcpStream::connect(server.address())
        .await
        .expect("raw TCP connects");
    let io = TokioIo::new(stream);
    let (mut sender, connection) = hyper::client::conn::http2::handshake(TokioExecutor::new(), io)
        .await
        .expect("HTTP/2 handshake");
    let connection_task = tokio::spawn(connection);

    // Valid gRPC frame header, one-byte invalid/truncated Protobuf varint body.
    let malformed = Bytes::from_static(&[0, 0, 0, 0, 1, 0x80]);
    let request = HttpRequest::post(format!(
        "http://{}/srotara.v1.LifecycleService/GetServerInfo",
        server.address()
    ))
    .header("content-type", "application/grpc")
    .header("te", "trailers")
    .body(Full::new(malformed))
    .expect("raw gRPC request");
    let response = sender
        .send_request(request)
        .await
        .expect("server returns safe gRPC error");
    assert_eq!(response.status(), 200);
    let header_status = response.headers().get("grpc-status").cloned();
    let collected = response
        .into_body()
        .collect()
        .await
        .expect("collect gRPC response");
    let trailer_status = collected
        .trailers()
        .and_then(|trailers| trailers.get("grpc-status"))
        .cloned();
    let grpc_status = header_status
        .or(trailer_status)
        .expect("gRPC failure status is present");
    assert_ne!(grpc_status, "0");

    drop(sender);
    let _ = connection_task.await;
    let mut client = server.lifecycle_client().await.expect("client reconnects");
    assert!(
        client
            .readiness(HealthRequest {})
            .await
            .expect("server remains ready")
            .into_inner()
            .serving
    );
    server.shutdown().await.expect("server stops");
}

#[tokio::test]
async fn forced_termination_releases_process_and_data_directory_lock() {
    let mut first = TestServer::start(TestServerOptions::default())
        .await
        .expect("first server starts");
    let data_dir = first.data_dir().to_path_buf();
    let _status = first.kill().await.expect("server is killed");
    assert!(first.try_wait().expect("query process").is_some());

    let second = TestServer::start(TestServerOptions {
        data_dir: Some(data_dir),
        ..TestServerOptions::default()
    })
    .await
    .expect("replacement server acquires released lock");
    second.shutdown().await.expect("replacement server stops");
}

#[tokio::test]
async fn version_command_is_machine_diagnostic_and_needs_no_config() {
    let output = Command::new(server_binary())
        .arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::from(
            File::create(
                tempdir()
                    .expect("temporary directory")
                    .path()
                    .join("version.stderr"),
            )
            .expect("stderr file"),
        ))
        .output()
        .await
        .expect("version command runs");
    assert!(output.status.success());
    let stdout = String::from_utf8_lossy(&output.stdout);
    for expected in [
        "commit=",
        "target=",
        "profile=",
        "api=1",
        "storage_format=1",
        "license=SSPL-1.0",
    ] {
        assert!(stdout.contains(expected), "missing {expected} in {stdout}");
    }
}
