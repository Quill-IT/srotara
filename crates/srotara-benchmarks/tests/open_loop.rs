use std::fs;

use serde_json::Value;
use srotara_api::v1 as api;
use srotara_api::v1::document_service_client::DocumentServiceClient;
use srotara_catalog::{
    Cardinality, CollectionDefinition, ExpirationPolicy, FieldDefinition, IndexDefinition,
    IndexType, ValueType,
};
use srotara_testkit::{TestServer, TestServerOptions};
use tempfile::tempdir;
use tokio::process::Command;

#[test]
fn phase0_contract_artifacts_parse() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let workloads =
        fs::read(root.join("benchmarks/phase0/workloads.yaml")).expect("workload manifest");
    let peer =
        fs::read(root.join("benchmarks/phase0/peer-run.example.yaml")).expect("peer manifest");
    let schema = fs::read(root.join("benchmark-results/schema-v3.json")).expect("result schema");
    let _: serde_yaml::Value = serde_yaml::from_slice(&workloads).expect("workload YAML");
    let _: serde_yaml::Value = serde_yaml::from_slice(&peer).expect("peer YAML");
    let _: Value = serde_json::from_slice(&schema).expect("schema JSON");
}

fn definition() -> CollectionDefinition {
    CollectionDefinition {
        name: "OpenLoopSmoke".to_owned(),
        schema_version: 1,
        expiration: ExpirationPolicy::default(),
        fields: vec![
            FieldDefinition {
                name: "id".to_owned(),
                value_type: ValueType::String,
                cardinality: Cardinality::Scalar,
                key: true,
                index: None,
                nullable: Some(false),
                precision: None,
                scale: None,
            },
            FieldDefinition {
                name: "category".to_owned(),
                value_type: ValueType::String,
                cardinality: Cardinality::Scalar,
                key: false,
                index: Some(IndexDefinition {
                    index_type: IndexType::String,
                }),
                nullable: Some(false),
                precision: None,
                scale: None,
            },
            FieldDefinition {
                name: "score".to_owned(),
                value_type: ValueType::Int64,
                cardinality: Cardinality::Scalar,
                key: false,
                index: Some(IndexDefinition {
                    index_type: IndexType::Numeric,
                }),
                nullable: Some(false),
                precision: None,
                scale: None,
            },
        ],
    }
}

fn int64_definition() -> CollectionDefinition {
    CollectionDefinition {
        name: "OpenLoopInt64".to_owned(),
        schema_version: 1,
        expiration: ExpirationPolicy::default(),
        fields: vec![
            FieldDefinition {
                name: "id".to_owned(),
                value_type: ValueType::Int64,
                cardinality: Cardinality::Scalar,
                key: true,
                index: None,
                nullable: Some(false),
                precision: None,
                scale: None,
            },
            FieldDefinition {
                name: "category".to_owned(),
                value_type: ValueType::String,
                cardinality: Cardinality::Scalar,
                key: false,
                index: None,
                nullable: Some(false),
                precision: None,
                scale: None,
            },
        ],
    }
}

#[tokio::test]
async fn open_loop_binary_drives_a_real_server_and_writes_schema_v3() {
    let server = TestServer::start(TestServerOptions {
        collections: vec![definition(), int64_definition()],
        performance_sample_rate: 1,
        ..TestServerOptions::default()
    })
    .await
    .expect("start server");
    let mut documents = DocumentServiceClient::connect(server.endpoint())
        .await
        .expect("document client");
    for index in 0..100 {
        documents
            .put_document(api::PutDocumentRequest {
                collection: "OpenLoopSmoke".to_owned(),
                document: Some(api::DocumentInput {
                    representation: Some(api::document_input::Representation::Json(
                        serde_json::to_vec(&serde_json::json!({
                            "id": format!("record-{index:08}"),
                            "category": format!("group-{:04}", index % 10),
                            "score": index,
                        }))
                        .expect("document JSON"),
                    )),
                }),
                expiration: None,
            })
            .await
            .expect("put document");
        documents
            .put_document(api::PutDocumentRequest {
                collection: "OpenLoopInt64".to_owned(),
                document: Some(api::DocumentInput {
                    representation: Some(api::document_input::Representation::Json(
                        serde_json::to_vec(&serde_json::json!({
                            "id": index + 1,
                            "category": format!("group-{:04}", index % 10),
                        }))
                        .expect("INT64 document JSON"),
                    )),
                }),
                expiration: None,
            })
            .await
            .expect("put INT64 document");
    }

    let artifacts = tempdir().expect("artifacts");
    let output = artifacts.path().join("open-loop.json");
    let endpoint = format!("http://{}", server.ready_state().grpc_address);
    let mut command = Command::new(env!("CARGO_BIN_EXE_open-loop-load"));
    command.args([
        "--endpoint",
        &endpoint,
        "--collection",
        "OpenLoopSmoke",
        "--operation",
        "key-hit",
        "--target-rps",
        "100",
        "--duration-seconds",
        "1",
        "--warmup-seconds",
        "0",
        "--workers",
        "2",
        "--queue-per-worker",
        "8",
        "--records",
        "100",
        "--resource-profile",
        "linux-2cpu-8gb",
        "--server-commit",
        "integration-test",
        "--output",
        output.to_str().expect("UTF-8 output path"),
    ]);
    if cfg!(target_os = "linux") {
        command
            .arg("--server-pid")
            .arg(server.ready_state().process_id.to_string());
    }
    let status = command.status().await.expect("run open-loop binary");
    assert!(status.success());
    let report: Value =
        serde_json::from_slice(&fs::read(output).expect("result file")).expect("result JSON");
    assert_eq!(report["schema_version"], 3);
    assert_eq!(report["benchmark"], "phase0-load-single-node");
    assert_eq!(report["workload"]["load_model"], "open-loop");
    assert_eq!(report["workload"]["channels"], 1);
    assert_eq!(report["workload"]["key_type"], "string");
    assert_eq!(report["result"]["offered"], 100);
    assert_eq!(report["result"]["completed"], 100);
    assert_eq!(report["result"]["errors"], 0);
    assert_eq!(report["result"]["rejected_arrivals"], 0);
    assert!(report["result"]["end_to_end_latency_microseconds"]["p99"].is_u64());
    if cfg!(target_os = "linux") {
        assert_eq!(report["host_metrics"]["capture"], "linux-procfs");
        assert!(report["host_metrics"]["rss_bytes_after"].is_u64());
        assert!(report["host_metrics"]["cpu_ticks_delta"].is_u64());
    }

    for operation in ["key-miss", "string-equality", "numeric-range"] {
        let output = artifacts.path().join(format!("open-loop-{operation}.json"));
        let mut command = Command::new(env!("CARGO_BIN_EXE_open-loop-load"));
        command.args([
            "--endpoint",
            &endpoint,
            "--collection",
            "OpenLoopSmoke",
            "--operation",
            operation,
            "--target-rps",
            "10",
            "--duration-seconds",
            "1",
            "--warmup-seconds",
            "0",
            "--workers",
            "2",
            "--queue-per-worker",
            "8",
            "--records",
            "100",
            "--equality-cardinality",
            "10",
            "--resource-profile",
            "linux-2cpu-8gb",
            "--server-commit",
            "integration-test",
            "--output",
            output.to_str().expect("UTF-8 output path"),
        ]);
        let status = command.status().await.expect("run workload");
        assert!(status.success(), "{operation} process failed");
        let report: Value =
            serde_json::from_slice(&fs::read(output).expect("result file")).expect("result JSON");
        assert_eq!(report["workload"]["operation"], operation);
        assert_eq!(report["result"]["completed"], 10);
        assert_eq!(report["result"]["errors"], 0);
        assert_eq!(report["result"]["rejected_arrivals"], 0);
    }

    let output = artifacts.path().join("open-loop-int64.json");
    let status = Command::new(env!("CARGO_BIN_EXE_open-loop-load"))
        .args([
            "--endpoint",
            &endpoint,
            "--collection",
            "OpenLoopInt64",
            "--operation",
            "key-hit",
            "--load-model",
            "closed-loop",
            "--duration-seconds",
            "1",
            "--warmup-seconds",
            "0",
            "--workers",
            "4",
            "--channels",
            "2",
            "--queue-per-worker",
            "8",
            "--records",
            "100",
            "--key-type",
            "int64",
            "--int64-key-start",
            "1",
            "--fields",
            "id",
            "--resource-profile",
            "linux-2cpu-8gb",
            "--server-commit",
            "integration-test",
            "--output",
            output.to_str().expect("UTF-8 INT64 output path"),
        ])
        .status()
        .await
        .expect("run INT64 workload");
    assert!(status.success(), "INT64 workload process failed");
    let report: Value = serde_json::from_slice(&fs::read(output).expect("INT64 result file"))
        .expect("INT64 result JSON");
    assert_eq!(report["schema_version"], 3);
    assert_eq!(report["workload"]["load_model"], "closed-loop");
    assert!(report["workload"]["target_rps"].is_null());
    assert_eq!(report["workload"]["channels"], 2);
    assert_eq!(report["workload"]["key_type"], "int64");
    assert_eq!(report["workload"]["int64_key_start"], 1);
    assert_eq!(report["workload"]["projection_fields"][0], "id");
    assert!(
        report["result"]["completed"]
            .as_u64()
            .is_some_and(|value| value > 0)
    );
    assert_eq!(report["result"]["errors"], 0);
    server.shutdown().await.expect("shutdown");
}
