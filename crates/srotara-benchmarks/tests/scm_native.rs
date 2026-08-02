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
fn native_comparison_schema_parses() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let schema = fs::read(root.join("benchmark-results/scm-native-schema-v1.json"))
        .expect("native comparison schema");
    let _: Value = serde_json::from_slice(&schema).expect("schema JSON");
}

fn definition() -> CollectionDefinition {
    CollectionDefinition {
        name: "SCMItemMember".to_owned(),
        schema_version: 1,
        expiration: ExpirationPolicy::default(),
        fields: vec![
            FieldDefinition {
                name: "item_id".to_owned(),
                value_type: ValueType::Int64,
                cardinality: Cardinality::Scalar,
                key: true,
                index: None,
                nullable: Some(false),
                precision: None,
                scale: None,
            },
            FieldDefinition {
                name: "item_code".to_owned(),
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
                name: "class_code".to_owned(),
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
                name: "assortment_rank".to_owned(),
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

#[tokio::test]
async fn native_comparison_drives_real_srotara_key_index_range_and_batch_paths() {
    let server = TestServer::start(TestServerOptions {
        collections: vec![definition()],
        performance_sample_rate: 0,
        ..TestServerOptions::default()
    })
    .await
    .expect("start server");
    let mut documents = DocumentServiceClient::connect(server.endpoint())
        .await
        .expect("document client");
    for item_id in 1..=300_i64 {
        documents
            .put_document(api::PutDocumentRequest {
                collection: "SCMItemMember".to_owned(),
                document: Some(api::DocumentInput {
                    representation: Some(api::document_input::Representation::Json(
                        serde_json::to_vec(&serde_json::json!({
                            "item_id": item_id,
                            "item_code": format!("ITEM-{item_id:010}"),
                            "class_code": format!("CLASS-{:05}", (item_id - 1) % 10),
                            "assortment_rank": item_id,
                        }))
                        .expect("document JSON"),
                    )),
                }),
                expiration: None,
            })
            .await
            .expect("put document");
    }

    let artifacts = tempdir().expect("artifacts");
    let output = artifacts.path().join("scm-native.json");
    let endpoint = format!("http://{}", server.ready_state().grpc_address);
    let status = Command::new(env!("CARGO_BIN_EXE_scm-native-compare"))
        .args([
            "--srotara-endpoint",
            &endpoint,
            "--backend",
            "srotara",
            "--records",
            "300",
            "--workers",
            "2",
            "--duration-seconds",
            "1",
            "--warmup-seconds",
            "1",
            "--repetitions",
            "1",
            "--batch-size",
            "32",
            "--output",
            output.to_str().expect("UTF-8 output path"),
        ])
        .status()
        .await
        .expect("run comparison binary");
    assert!(status.success());

    let report: Value = serde_json::from_slice(&fs::read(output).expect("comparison report"))
        .expect("valid report JSON");
    assert_eq!(report["schema_version"], 1);
    assert_eq!(report["status"], "complete");
    assert_eq!(report["method"]["workers"], 2);
    assert_eq!(report["method"]["batch_size"], 32);
    assert_eq!(report["measurements"].as_array().map(Vec::len), Some(4));
    for measurement in report["measurements"].as_array().expect("measurements") {
        assert_eq!(measurement["errors"], 0);
        assert!(measurement["operations"].as_u64().unwrap_or(0) > 0);
    }
    let paths = report["summaries"]
        .as_array()
        .expect("summaries")
        .iter()
        .filter_map(|summary| summary["path"].as_str())
        .collect::<Vec<_>>();
    assert!(paths.contains(&"srotara"));
    assert!(paths.contains(&"srotara-batch"));
}
