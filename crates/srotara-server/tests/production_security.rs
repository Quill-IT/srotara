use std::error::Error;
use std::fs;
use std::process::Stdio;
use std::time::{Duration, Instant};

use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, ExtendedKeyUsagePurpose, IsCa, KeyPair,
};
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};
use srotara_api::v1::collection_service_client::CollectionServiceClient;
use srotara_api::v1::document_service_client::DocumentServiceClient;
use srotara_api::v1::lifecycle_service_client::LifecycleServiceClient;
use srotara_api::v1::{
    GetInt64FieldsLookup, GetInt64FieldsOpen, GetInt64FieldsRequest, GetServerInfoRequest,
    ListCollectionsRequest, PutDocumentItem, ShutdownRequest, get_int64_fields_request,
};
use srotara_testkit::server_binary;
use tempfile::TempDir;
use tokio::process::{Child, Command};
use tonic::metadata::MetadataValue;
use tonic::transport::{Certificate, Channel, ClientTlsConfig, Endpoint, Identity};
use tonic::{Code, Request};
use tonic_health::pb::HealthCheckRequest;
use tonic_health::pb::health_client::HealthClient;

const ADMIN_TOKEN: &str = "phase7-admin-token";
const READER_TOKEN: &str = "phase7-reader-token";
const QUOTA_TOKEN: &str = "phase7-quota-token";

#[tokio::test]
async fn production_refuses_insecure_startup_profiles() -> Result<(), Box<dyn Error>> {
    let root = TempDir::new()?;
    let tls = json!({
        "enabled": true,
        "certificate_path": root.path().join("unused-server.pem"),
        "private_key_path": root.path().join("unused-server-key.pem")
    });
    let secure_listener = |listen: &str| {
        json!({
            "listen": listen,
            "max_decoding_message_bytes": 65536,
            "max_encoding_message_bytes": 4194304,
            "max_concurrent_requests": 256,
            "request_timeout_ms": 30000,
            "tls": tls.clone()
        })
    };
    let admin = principal("admin", "platform", "admin", Some(ADMIN_TOKEN), None, 100);
    let valid_security = json!({
        "authentication_required": true,
        "reflection_enabled": false,
        "principals": [admin]
    });
    let base = |case: &str| {
        json!({
            "config_version": 1,
            "mode": "production",
            "node_id": format!("phase7-refusal-{case}"),
            "data_dir": root.path().join(format!("data-{case}")),
            "grpc": secure_listener("127.0.0.1:17777"),
            "admin_grpc": secure_listener("127.0.0.1:17778"),
            "security": valid_security.clone(),
            "shutdown_grace_ms": 5000,
            "log": { "filter": "info", "json": true },
            "ready_file": root.path().join(format!("ready-{case}.json")),
            "collections": []
        })
    };

    let mut plaintext = base("plaintext");
    plaintext["grpc"]["tls"] = json!({ "enabled": false });
    assert_startup_refused(
        root.path(),
        "plaintext",
        plaintext,
        "production mode requires TLS",
    )
    .await?;

    let mut missing_admin = base("missing-admin");
    missing_admin
        .as_object_mut()
        .expect("object")
        .remove("admin_grpc");
    assert_startup_refused(
        root.path(),
        "missing-admin",
        missing_admin,
        "production mode requires a distinct admin_grpc listener",
    )
    .await?;

    let mut shared_admin = base("shared-admin");
    shared_admin["admin_grpc"]["listen"] = json!("127.0.0.1:17777");
    assert_startup_refused(
        root.path(),
        "shared-admin",
        shared_admin,
        "production mode requires a distinct admin_grpc listener",
    )
    .await?;

    let mut anonymous = base("anonymous");
    anonymous["security"] = json!({
        "authentication_required": false,
        "reflection_enabled": false,
        "principals": []
    });
    assert_startup_refused(
        root.path(),
        "anonymous",
        anonymous,
        "production mode requires authentication and at least one admin principal",
    )
    .await?;

    let mut missing_admin_identity = base("missing-admin-identity");
    missing_admin_identity["security"] = json!({
        "authentication_required": true,
        "reflection_enabled": false,
        "principals": [principal(
            "reader",
            "tenant-a",
            "reader",
            Some(READER_TOKEN),
            None,
            100
        )]
    });
    assert_startup_refused(
        root.path(),
        "missing-admin-identity",
        missing_admin_identity,
        "production mode requires authentication and at least one admin principal",
    )
    .await?;

    let mut reflection = base("reflection");
    reflection["security"]["reflection_enabled"] = json!(true);
    assert_startup_refused(
        root.path(),
        "reflection",
        reflection,
        "gRPC reflection is restricted to development mode",
    )
    .await?;
    Ok(())
}

async fn assert_startup_refused(
    root: &std::path::Path,
    case: &str,
    configuration: serde_json::Value,
    expected_error: &str,
) -> Result<(), Box<dyn Error>> {
    let config_path = root.join(format!("refusal-{case}.yaml"));
    fs::write(&config_path, serde_yaml::to_string(&configuration)?)?;
    let output = Command::new(server_binary())
        .arg("--config")
        .arg(&config_path)
        .stdin(Stdio::null())
        .output()
        .await?;
    assert_eq!(output.status.code(), Some(2), "{case} unexpectedly started");
    assert!(output.stdout.is_empty(), "{case} wrote unexpected stdout");
    let stderr = String::from_utf8(output.stderr)?;
    assert!(
        stderr.contains(expected_error),
        "{case} returned the wrong safe startup error: {stderr}"
    );
    assert!(!stderr.contains(&root.display().to_string()));
    assert!(
        !configuration["ready_file"]
            .as_str()
            .is_some_and(|path| std::path::Path::new(path).exists())
    );
    Ok(())
}

#[derive(Debug, Deserialize)]
struct ReadyState {
    grpc_address: String,
    grpc_tls: bool,
    admin_grpc_address: Option<String>,
    admin_grpc_tls: bool,
}

struct TestPki {
    ca_pem: String,
    server_pem: String,
    server_key_pem: String,
    client_pem: String,
    client_key_pem: String,
    client_der_sha256: String,
    transport_client_pem: String,
    transport_client_key_pem: String,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn production_tls_mtls_roles_listener_quota_and_redaction() -> Result<(), Box<dyn Error>> {
    let root = TempDir::new()?;
    let pki = test_pki()?;
    let ca_path = root.path().join("ca.pem");
    let server_path = root.path().join("server.pem");
    let server_key_path = root.path().join("server-key.pem");
    let client_path = root.path().join("client.pem");
    let client_key_path = root.path().join("client-key.pem");
    fs::write(&ca_path, &pki.ca_pem)?;
    fs::write(&server_path, &pki.server_pem)?;
    fs::write(&server_key_path, &pki.server_key_pem)?;
    fs::write(&client_path, &pki.client_pem)?;
    fs::write(&client_key_path, &pki.client_key_pem)?;

    let ready_path = root.path().join("ready.json");
    let data_path = root.path().join("data");
    let config_path = root.path().join("server.yaml");
    let stdout_path = root.path().join("stdout.log");
    let stderr_path = root.path().join("stderr.log");
    let listener = |ca: &std::path::Path| {
        json!({
            "listen": "127.0.0.1:0",
            "max_decoding_message_bytes": 65536,
            "max_encoding_message_bytes": 4194304,
            "max_concurrent_requests": 256,
            "request_timeout_ms": 30000,
            "tls": {
                "enabled": true,
                "certificate_path": server_path,
                "private_key_path": server_key_path,
                "client_ca_path": ca,
            }
        })
    };
    let configuration = json!({
        "config_version": 1,
        "mode": "production",
        "node_id": "phase7-security-node",
        "data_dir": data_path,
        "grpc": listener(&ca_path),
        "admin_grpc": listener(&ca_path),
        "security": {
            "authentication_required": true,
            "reflection_enabled": false,
            "max_bulk_items": 2,
            "max_bulk_bytes": 1048576,
            "principals": [
                principal("reader", "tenant-a", "reader", Some(READER_TOKEN), None, 100),
                principal("admin", "platform", "admin", Some(ADMIN_TOKEN), None, 100),
                principal("quota", "tenant-a", "reader", Some(QUOTA_TOKEN), None, 1),
                principal(
                    "mtls-writer",
                    "tenant-a",
                    "writer",
                    None,
                    Some(&pki.client_der_sha256),
                    100
                )
            ]
        },
        "storage": {
            "recovery_log_bytes": 4194304,
            "primary_delta_bytes": 4194304,
            "flush_interval_ms": 10,
            "compaction_generation_trigger": 8,
            "compaction_max_input_bytes": 17179869184_u64,
            "compaction_memory_budget_bytes": 268435456,
            "compaction_io_bytes_per_second": 0,
            "compaction_cpu_yield_documents": 4096,
            "minimum_free_disk_bytes": 0,
            "emergency_reserve_bytes": 0
        },
        "shutdown_grace_ms": 5000,
        "log": { "filter": "info", "json": true },
        "ready_file": ready_path,
        "collections": []
    });
    fs::write(&config_path, serde_yaml::to_string(&configuration)?)?;

    let mut command = Command::new(server_binary());
    command
        .arg("--config")
        .arg(&config_path)
        .stdin(Stdio::null())
        .stdout(Stdio::from(fs::File::create(&stdout_path)?))
        .stderr(Stdio::from(fs::File::create(&stderr_path)?))
        .kill_on_drop(true);
    let mut child = command.spawn()?;
    let ready = wait_ready(&mut child, &ready_path).await?;
    assert!(ready.grpc_tls);
    assert!(ready.admin_grpc_tls);
    let admin_address = ready
        .admin_grpc_address
        .as_deref()
        .ok_or("admin listener was not published")?;
    assert_ne!(ready.grpc_address, admin_address);

    let client_identity = Identity::from_pem(&pki.client_pem, &pki.client_key_pem);
    let transport_identity =
        Identity::from_pem(&pki.transport_client_pem, &pki.transport_client_key_pem);
    let data_channel =
        secure_channel(&ready.grpc_address, &pki.ca_pem, transport_identity.clone()).await?;
    let admin_channel =
        secure_channel(admin_address, &pki.ca_pem, transport_identity.clone()).await?;

    let mut health = HealthClient::new(data_channel.clone());
    health
        .check(HealthCheckRequest {
            service: "srotara.v1.LifecycleService".to_owned(),
        })
        .await?;

    let mut lifecycle = LifecycleServiceClient::new(data_channel.clone());
    let unauthenticated = lifecycle
        .get_server_info(GetServerInfoRequest {})
        .await
        .expect_err("missing application identity must fail");
    assert_eq!(unauthenticated.code(), Code::Unauthenticated);
    assert!(unauthenticated.metadata().get("x-request-id").is_some());

    let reader_info = lifecycle
        .get_server_info(authenticated(GetServerInfoRequest {}, READER_TOKEN))
        .await?
        .into_inner();
    assert_eq!(reader_info.product, "srotara");

    let mut admin = CollectionServiceClient::new(admin_channel.clone());
    let denied = admin
        .list_collections(authenticated(
            ListCollectionsRequest::default(),
            READER_TOKEN,
        ))
        .await
        .expect_err("reader must not use control-plane operations");
    assert_eq!(denied.code(), Code::PermissionDenied);
    assert!(denied.metadata().get("x-request-id").is_some());
    admin
        .list_collections(authenticated(
            ListCollectionsRequest::default(),
            ADMIN_TOKEN,
        ))
        .await?;

    let data_shutdown = lifecycle
        .shutdown(authenticated(
            ShutdownRequest {
                reason: "must-use-admin-plane".to_owned(),
            },
            ADMIN_TOKEN,
        ))
        .await
        .expect_err("shutdown must be absent from the data plane");
    assert_eq!(data_shutdown.code(), Code::PermissionDenied);

    let mtls_channel = secure_channel(&ready.grpc_address, &pki.ca_pem, client_identity).await?;
    let mut mtls_lifecycle = LifecycleServiceClient::new(mtls_channel.clone());
    mtls_lifecycle
        .get_server_info(GetServerInfoRequest {})
        .await?;

    let mut quota_client = LifecycleServiceClient::new(data_channel.clone());
    quota_client
        .get_server_info(authenticated(GetServerInfoRequest {}, QUOTA_TOKEN))
        .await?;
    let quota_denied = quota_client
        .get_server_info(authenticated(GetServerInfoRequest {}, QUOTA_TOKEN))
        .await
        .expect_err("principal quota must be enforced");
    assert_eq!(quota_denied.code(), Code::ResourceExhausted);

    let point_stream_items = || {
        tokio_stream::iter([
            GetInt64FieldsRequest {
                item: Some(get_int64_fields_request::Item::Open(GetInt64FieldsOpen {
                    collection: "missing".to_owned(),
                    field_id: 0,
                })),
            },
            GetInt64FieldsRequest {
                item: Some(get_int64_fields_request::Item::Lookup(
                    GetInt64FieldsLookup {
                        sequence: 1,
                        key: 1,
                    },
                )),
            },
        ])
    };
    let mut point_reads = DocumentServiceClient::new(data_channel.clone());
    assert_eq!(
        point_reads
            .get_int64_fields(Request::new(point_stream_items()))
            .await
            .expect_err("unauthenticated point stream must fail")
            .code(),
        Code::Unauthenticated
    );
    let mut authorized_stream = point_reads
        .get_int64_fields(authenticated(point_stream_items(), READER_TOKEN))
        .await?
        .into_inner();
    let missing_collection = authorized_stream
        .message()
        .await?
        .ok_or("authorized point stream ended early")?;
    assert_eq!(
        missing_collection.error.ok_or("typed stream error")?.code,
        srotara_api::v1::ErrorCode::CollectionNotFound as i32
    );

    let mut documents = DocumentServiceClient::new(mtls_channel);
    let mut stream = documents
        .put_documents(Request::new(tokio_stream::iter([
            PutDocumentItem::default(),
            PutDocumentItem::default(),
            PutDocumentItem::default(),
        ])))
        .await?
        .into_inner();
    let stream_denied = loop {
        match stream.message().await {
            Ok(Some(_)) => {}
            Ok(None) => return Err("bulk stream ended without enforcing its quota".into()),
            Err(error) => break error,
        }
    };
    assert_eq!(stream_denied.code(), Code::ResourceExhausted);

    let wrong_ca = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()])?;
    let wrong_ca_error = secure_channel(
        &ready.grpc_address,
        &wrong_ca.cert.pem(),
        transport_identity,
    )
    .await
    .expect_err("untrusted server identity must fail");
    assert!(
        !wrong_ca_error
            .to_string()
            .contains(&data_path.display().to_string())
    );

    let mut admin_lifecycle = LifecycleServiceClient::new(admin_channel);
    admin_lifecycle
        .shutdown(authenticated(
            ShutdownRequest {
                reason: "phase7-test-complete".to_owned(),
            },
            ADMIN_TOKEN,
        ))
        .await?;
    let status = tokio::time::timeout(Duration::from_secs(20), child.wait()).await??;
    assert!(status.success());

    let stdout = fs::read_to_string(stdout_path)?;
    let stderr = fs::read_to_string(stderr_path)?;
    for output in [&stdout, &stderr] {
        assert!(!output.contains(ADMIN_TOKEN));
        assert!(!output.contains(READER_TOKEN));
        assert!(!output.contains(&data_path.display().to_string()));
        assert!(!output.contains("\"document_json\""));
    }
    Ok(())
}

fn principal(
    id: &str,
    tenant: &str,
    role: &str,
    token: Option<&str>,
    certificate_digest: Option<&str>,
    requests_per_second: u32,
) -> serde_json::Value {
    json!({
        "id": id,
        "tenant": tenant,
        "role": role,
        "bearer_token_sha256": token.map(token_digest),
        "client_certificate_sha256": certificate_digest,
        "requests_per_second": requests_per_second
    })
}

fn token_digest(token: &str) -> String {
    format!("{:x}", Sha256::digest(token.as_bytes()))
}

fn authenticated<T>(message: T, token: &str) -> Request<T> {
    let mut request = Request::new(message);
    let value = MetadataValue::try_from(format!("Bearer {token}"))
        .expect("test token is valid ASCII metadata");
    request.metadata_mut().insert("authorization", value);
    request
}

async fn secure_channel(
    address: &str,
    ca_pem: &str,
    identity: Identity,
) -> Result<Channel, tonic::transport::Error> {
    Endpoint::from_shared(format!("https://{address}"))?
        .tls_config(
            ClientTlsConfig::new()
                .ca_certificate(Certificate::from_pem(ca_pem))
                .identity(identity)
                .domain_name("localhost"),
        )?
        .connect()
        .await
}

async fn wait_ready(
    child: &mut Child,
    path: &std::path::Path,
) -> Result<ReadyState, Box<dyn Error>> {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(status) = child.try_wait()? {
            return Err(format!("server exited before readiness: {status}").into());
        }
        if let Ok(contents) = fs::read(path)
            && let Ok(state) = serde_json::from_slice(&contents)
        {
            return Ok(state);
        }
        if Instant::now() >= deadline {
            return Err("server readiness timeout".into());
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn test_pki() -> Result<TestPki, rcgen::Error> {
    let mut ca_params = CertificateParams::new(Vec::<String>::new())?;
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = CertifiedIssuer::self_signed(ca_params, KeyPair::generate()?)?;

    let mut server_params =
        CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()])?;
    server_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let server_key = KeyPair::generate()?;
    let server = server_params.signed_by(&server_key, &ca)?;

    let mut client_params = CertificateParams::new(vec!["phase7-client".to_owned()])?;
    client_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    let client_key = KeyPair::generate()?;
    let client = client_params.signed_by(&client_key, &ca)?;
    let mut transport_params = CertificateParams::new(vec!["phase7-transport".to_owned()])?;
    transport_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
    let transport_key = KeyPair::generate()?;
    let transport_client = transport_params.signed_by(&transport_key, &ca)?;
    Ok(TestPki {
        ca_pem: ca.pem(),
        server_pem: server.pem(),
        server_key_pem: server_key.serialize_pem(),
        client_pem: client.pem(),
        client_key_pem: client_key.serialize_pem(),
        client_der_sha256: format!("{:x}", Sha256::digest(client.der().as_ref())),
        transport_client_pem: transport_client.pem(),
        transport_client_key_pem: transport_key.serialize_pem(),
    })
}
