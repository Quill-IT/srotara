use std::env;
use std::fs;
use std::path::PathBuf;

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
use tokio_stream::{StreamExt, iter};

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
    let records = benchmark_value("SROTARA_SCM_BENCH_RECORDS", 300_i64);
    let workers = env::var("SROTARA_SCM_BENCH_WORKERS")
        .map(|value| {
            value
                .split(',')
                .map(|worker| worker.parse::<usize>().expect("valid worker count"))
                .collect::<Vec<_>>()
        })
        .unwrap_or_else(|_| vec![2]);
    let duration_seconds = benchmark_value("SROTARA_SCM_BENCH_DURATION_SECONDS", 1_u64);
    let warmup_seconds = benchmark_value("SROTARA_SCM_BENCH_WARMUP_SECONDS", 1_u64);
    let repetitions = benchmark_value("SROTARA_SCM_BENCH_REPETITIONS", 1_u32);
    let batch_size = benchmark_value("SROTARA_SCM_BENCH_BATCH_SIZE", 32_usize);
    let pipeline_depths = env::var("SROTARA_SCM_BENCH_PIPELINE_DEPTHS")
        .map(|value| {
            value
                .split(',')
                .map(|depth| depth.parse::<usize>().expect("valid pipeline depth"))
                .collect::<Vec<_>>()
        })
        .unwrap_or_else(|_| vec![benchmark_value("SROTARA_SCM_BENCH_PIPELINE_DEPTH", 4_usize)]);
    let performance_sample_rate = benchmark_value("SROTARA_SCM_BENCH_SAMPLE_RATE", 0_u64);
    let workloads = env::var("SROTARA_SCM_BENCH_WORKLOADS")
        .unwrap_or_else(|_| "item-key,item-string,item-range,planning-screen".to_owned());
    let backend = env::var("SROTARA_SCM_BENCH_BACKEND").unwrap_or_else(|_| "srotara".to_owned());
    let resource_profile = env::var("SROTARA_SCM_BENCH_RESOURCE_PROFILE")
        .unwrap_or_else(|_| "integration-functional-only".to_owned());
    let workload_count = workloads.split(',').count();
    let generation_bytes =
        benchmark_value("SROTARA_SCM_BENCH_GENERATION_BYTES", 4_usize * 1024 * 1024);
    let flush_interval_ms = benchmark_value("SROTARA_SCM_BENCH_FLUSH_INTERVAL_MS", 10_u64);
    let server = TestServer::start(TestServerOptions {
        collections: vec![definition()],
        resp_listen: Some("127.0.0.1:0".to_owned()),
        performance_sample_rate,
        recovery_log_bytes: generation_bytes,
        primary_delta_bytes: generation_bytes,
        flush_interval_ms,
        ..TestServerOptions::default()
    })
    .await
    .expect("start server");
    let mut documents = DocumentServiceClient::connect(server.endpoint())
        .await
        .expect("document client");
    let mut loaded = 0_i64;
    while loaded < records {
        let first = loaded + 1;
        let last = records.min(first + 100_000 - 1);
        let items = (first..=last).map(|item_id| api::PutDocumentItem {
            item_id: format!("load-{item_id}"),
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
        });
        let mut results = documents
            .put_documents(iter(items))
            .await
            .expect("stream load")
            .into_inner();
        while let Some(result) = results.next().await {
            let result = result.expect("load result");
            assert!(result.error.is_none(), "load failed: {:?}", result.error);
            loaded += 1;
        }
        assert_eq!(loaded, last);
    }
    assert_eq!(loaded, records);

    let artifacts = tempdir().expect("artifacts");
    let output_template = env::var_os("SROTARA_SCM_BENCH_OUTPUT")
        .map(PathBuf::from)
        .unwrap_or_else(|| artifacts.path().join("scm-native.json"));
    let endpoint = format!("http://{}", server.ready_state().grpc_address);
    let resp_endpoint = server
        .ready_state()
        .resp_address
        .as_deref()
        .expect("RESP3 endpoint")
        .to_owned();
    let compare_binary = env::var_os("SROTARA_SCM_COMPARE_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_BIN_EXE_scm-native-compare")));
    for worker_count in workers {
        for pipeline_depth in &pipeline_depths {
            let output = PathBuf::from(
                output_template
                    .to_string_lossy()
                    .replace("{workers}", &worker_count.to_string())
                    .replace("{pipeline_depth}", &pipeline_depth.to_string()),
            );
            let status = Command::new(&compare_binary)
                .args([
                    "--srotara-endpoint",
                    &endpoint,
                    "--backend",
                    &backend,
                    "--resp-endpoint",
                    &resp_endpoint,
                    "--workloads",
                    &workloads,
                    "--records",
                    &records.to_string(),
                    "--workers",
                    &worker_count.to_string(),
                    "--duration-seconds",
                    &duration_seconds.to_string(),
                    "--warmup-seconds",
                    &warmup_seconds.to_string(),
                    "--repetitions",
                    &repetitions.to_string(),
                    "--resource-profile",
                    &resource_profile,
                    "--batch-size",
                    &batch_size.to_string(),
                    "--pipeline-depth",
                    &pipeline_depth.to_string(),
                    "--output",
                    output.to_str().expect("UTF-8 output path"),
                ])
                .status()
                .await
                .expect("run comparison binary");
            assert!(status.success());

            let report: Value =
                serde_json::from_slice(&fs::read(output).expect("comparison report"))
                    .expect("valid report JSON");
            assert_eq!(report["schema_version"], 1);
            assert_eq!(report["status"], "complete");
            assert_eq!(report["method"]["workers"], worker_count);
            assert_eq!(report["method"]["batch_size"], batch_size);
            assert_eq!(report["method"]["pipeline_depth"], *pipeline_depth);
            assert_eq!(
                report["srotara_profile"]["performance_delta"]["sample_rate"],
                performance_sample_rate
            );
            let minimum_measurements = usize::try_from(repetitions)
                .ok()
                .and_then(|count| count.checked_mul(workload_count))
                .expect("measurement count");
            let expected_srotara_measurements = if workloads
                .split(',')
                .any(|workload| workload == "item-key-stream")
            {
                minimum_measurements
                    .saturating_add(usize::try_from(repetitions).unwrap_or(usize::MAX))
            } else {
                minimum_measurements
            };
            let measurement_count = report["measurements"]
                .as_array()
                .map(Vec::len)
                .expect("measurements");
            if backend == "srotara" {
                assert_eq!(measurement_count, expected_srotara_measurements);
            } else {
                assert!(measurement_count >= minimum_measurements);
            }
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
            if workloads
                .split(',')
                .any(|workload| workload == "item-key-stream")
            {
                assert!(paths.contains(&"srotara-resp3"));
            }
            if backend != "srotara" {
                assert!(paths.contains(&"postgresql"));
            }
            if workloads
                .split(',')
                .any(|workload| workload == "planning-screen")
            {
                assert!(paths.contains(&"srotara-batch"));
            }
        }
    }
    server.shutdown().await.expect("cleanup shutdown");
}

fn benchmark_value<T>(name: &str, default: T) -> T
where
    T: std::str::FromStr,
    T::Err: std::fmt::Debug,
{
    env::var(name)
        .map(|value| value.parse().expect("valid benchmark environment value"))
        .unwrap_or(default)
}
