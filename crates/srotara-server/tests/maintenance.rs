use std::io::{Read, Seek, SeekFrom, Write};
use std::time::Duration;
use std::{fs, io};

use prost::Message;
use srotara_api::v1 as api;
use srotara_api::v1::collection_service_client::CollectionServiceClient;
use srotara_api::v1::document_service_client::DocumentServiceClient;
use srotara_api::v1::query_service_client::QueryServiceClient;
use srotara_catalog as catalog;
use srotara_testkit::{TestServer, TestServerOptions};
use tempfile::tempdir;
use tonic::transport::Channel;

static STORAGE_STRESS_GUARD: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn definition() -> catalog::CollectionDefinition {
    use catalog::{Cardinality, FieldDefinition, IndexDefinition, IndexType, ValueType};
    catalog::CollectionDefinition {
        name: "MaintenanceSearch".to_owned(),
        schema_version: 1,
        expiration: catalog::ExpirationPolicy::default(),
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
                name: "group".to_owned(),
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
            FieldDefinition {
                name: "payload".to_owned(),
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

fn options(data_dir: std::path::PathBuf) -> TestServerOptions {
    TestServerOptions {
        data_dir: Some(data_dir),
        collections: vec![definition()],
        recovery_log_bytes: 64 * 1024,
        primary_delta_bytes: 64 * 1024,
        compaction_generation_trigger: 64,
        ..TestServerOptions::default()
    }
}

fn document(index: usize, group: &str) -> api::DocumentInput {
    api::DocumentInput {
        representation: Some(api::document_input::Representation::Json(
            serde_json::to_vec(&serde_json::json!({
                "id": format!("record-{index:04}"),
                "group": group,
                "score": index,
                "payload": "x".repeat(512),
            }))
            .expect("JSON"),
        )),
    }
}

fn key(index: usize) -> api::PrimaryKey {
    api::PrimaryKey {
        value: Some(api::primary_key::Value::StringValue(format!(
            "record-{index:04}"
        ))),
    }
}

fn equality(group: &str) -> api::QueryExpression {
    api::QueryExpression {
        node: Some(api::query_expression::Node::Equals(
            api::EqualityPredicate {
                field: "group".to_owned(),
                value: Some(api::FieldValue {
                    kind: Some(api::field_value::Kind::StringValue(group.to_owned())),
                }),
            },
        )),
    }
}

#[allow(deprecated)]
async fn query_count(server: &TestServer, group: &str) -> usize {
    let mut queries = QueryServiceClient::connect(server.endpoint())
        .await
        .expect("queries");
    queries
        .execute_query(api::ExecuteQueryRequest {
            collection: "MaintenanceSearch".to_owned(),
            query: Vec::new(),
            expression: Some(equality(group)),
            fields: vec!["id".to_owned()],
            limit: 1_000,
            explain: true,
            cursor: String::new(),
            custom_predicate: None,
            consistency: 0,
            partial_result_policy: 0,
            topology_epoch: 0,
            response_format: api::DocumentResponseFormat::Json.into(),
        })
        .await
        .expect("query")
        .into_inner()
        .documents
        .len()
}

async fn run_maintenance(
    collections: &mut CollectionServiceClient<Channel>,
    kind: api::StorageMaintenanceKind,
) -> api::StorageMaintenanceOperation {
    let accepted = collections
        .start_storage_maintenance(api::StartStorageMaintenanceRequest {
            collection: "MaintenanceSearch".to_owned(),
            kind: kind as i32,
        })
        .await
        .expect("start maintenance")
        .into_inner();
    assert_eq!(
        api::OperationState::try_from(accepted.state).expect("accepted state"),
        api::OperationState::Pending
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let mut interval = tokio::time::interval(Duration::from_millis(10));
    loop {
        assert!(
            tokio::time::Instant::now() < deadline,
            "maintenance operation timed out"
        );
        interval.tick().await;
        let operation = collections
            .get_storage_maintenance(api::GetStorageMaintenanceRequest {
                operation_id: accepted.operation_id.clone(),
            })
            .await
            .expect("get maintenance")
            .into_inner();
        match api::OperationState::try_from(operation.state).expect("operation state") {
            api::OperationState::Pending => {}
            api::OperationState::Completed => return operation,
            state => panic!("maintenance failed: {state:?} {}", operation.message),
        }
    }
}

#[tokio::test]
async fn public_maintenance_compacts_rebuilds_and_restarts_without_query_drift() {
    let persistent = tempdir().expect("persistent data");
    let server = TestServer::start(options(persistent.path().join("data")))
        .await
        .expect("server");
    let mut documents = DocumentServiceClient::connect(server.endpoint())
        .await
        .expect("documents");
    for index in 0..300 {
        documents
            .put_document(api::PutDocumentRequest {
                collection: "MaintenanceSearch".to_owned(),
                document: Some(document(index, "original")),
                expiration: None,
            })
            .await
            .expect("initial put");
    }
    for index in 0..50 {
        documents
            .put_document(api::PutDocumentRequest {
                collection: "MaintenanceSearch".to_owned(),
                document: Some(document(index, "updated")),
                expiration: None,
            })
            .await
            .expect("replacement");
    }
    for index in 50..75 {
        documents
            .delete_document(api::DeleteDocumentRequest {
                collection: "MaintenanceSearch".to_owned(),
                key: Some(key(index)),
            })
            .await
            .expect("delete");
    }
    assert_eq!(query_count(&server, "original").await, 225);
    assert_eq!(query_count(&server, "updated").await, 50);

    let mut collections = CollectionServiceClient::connect(server.endpoint())
        .await
        .expect("collections");
    let before = collections
        .get_collection_status(api::GetCollectionStatusRequest {
            name: "MaintenanceSearch".to_owned(),
        })
        .await
        .expect("status before")
        .into_inner();
    assert!(before.sealed_generations > 1);

    run_maintenance(&mut collections, api::StorageMaintenanceKind::Flush).await;
    let compacted = run_maintenance(&mut collections, api::StorageMaintenanceKind::Compact).await;
    assert!(compacted.input_generations > 1);
    assert_eq!(compacted.output_generations, 1);
    assert!(compacted.bytes_reclaimed > 0);
    let rebuilt = run_maintenance(
        &mut collections,
        api::StorageMaintenanceKind::RebuildSecondary,
    )
    .await;
    assert_eq!(rebuilt.output_generations, 1);

    let after = collections
        .get_collection_status(api::GetCollectionStatusRequest {
            name: "MaintenanceSearch".to_owned(),
        })
        .await
        .expect("status after")
        .into_inner();
    assert_eq!(after.sealed_generations, 1);
    assert_eq!(after.compactions_completed, 2);
    assert!(after.compaction_bytes_reclaimed > 0);
    assert_eq!(query_count(&server, "original").await, 225);
    assert_eq!(query_count(&server, "updated").await, 50);
    server.shutdown().await.expect("shutdown");

    let restarted = TestServer::start(options(persistent.path().join("data")))
        .await
        .expect("restart");
    assert_eq!(query_count(&restarted, "original").await, 225);
    assert_eq!(query_count(&restarted, "updated").await, 50);
    let mut documents = DocumentServiceClient::connect(restarted.endpoint())
        .await
        .expect("restart documents");
    assert_eq!(
        documents
            .get_document(api::GetDocumentRequest {
                collection: "MaintenanceSearch".to_owned(),
                key: Some(key(0)),
                fields: Vec::new(),
                include_metadata: true,
                response_format: api::DocumentResponseFormat::Json.into(),
            })
            .await
            .expect("restart primary get")
            .into_inner()
            .metadata
            .expect("metadata")
            .document_version,
        2
    );
    restarted.shutdown().await.expect("restart shutdown");
}

fn corrupt_first_posting(data_dir: &std::path::Path) -> io::Result<()> {
    corrupt_first_file(data_dir, "postings-g")
}

fn corrupt_first_file(data_dir: &std::path::Path, prefix: &str) -> io::Result<()> {
    let collections = data_dir.join("collections");
    for collection in fs::read_dir(collections)? {
        let documents = collection?.path().join("documents");
        if !documents.exists() {
            continue;
        }
        for entry in fs::read_dir(documents)? {
            let entry = entry?;
            let name = entry.file_name();
            if name.to_string_lossy().starts_with(prefix) {
                let mut file = fs::OpenOptions::new()
                    .read(true)
                    .write(true)
                    .open(entry.path())?;
                file.seek(SeekFrom::Start(100))?;
                let mut byte = [0_u8; 1];
                file.read_exact(&mut byte)?;
                byte[0] ^= 0xff;
                file.seek(SeekFrom::Start(100))?;
                file.write_all(&byte)?;
                file.sync_all()?;
                return Ok(());
            }
        }
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        format!("{prefix} file not found"),
    ))
}

#[tokio::test]
#[allow(deprecated)]
async fn corrupt_secondary_is_quarantined_while_primary_reads_and_online_rebuild_continue() {
    let persistent = tempdir().expect("persistent data");
    let data_dir = persistent.path().join("data");
    let server = TestServer::start(options(data_dir.clone()))
        .await
        .expect("server");
    let mut documents = DocumentServiceClient::connect(server.endpoint())
        .await
        .expect("documents");
    for index in 0..160 {
        documents
            .put_document(api::PutDocumentRequest {
                collection: "MaintenanceSearch".to_owned(),
                document: Some(document(index, "quarantine")),
                expiration: None,
            })
            .await
            .expect("put");
    }
    let mut collections = CollectionServiceClient::connect(server.endpoint())
        .await
        .expect("collections");
    run_maintenance(&mut collections, api::StorageMaintenanceKind::Compact).await;
    server.shutdown().await.expect("shutdown");
    corrupt_first_posting(&data_dir).expect("corrupt posting");

    let restarted = TestServer::start(options(data_dir))
        .await
        .expect("quarantined restart remains ready");
    let mut documents = DocumentServiceClient::connect(restarted.endpoint())
        .await
        .expect("documents");
    assert_eq!(
        documents
            .get_document(api::GetDocumentRequest {
                collection: "MaintenanceSearch".to_owned(),
                key: Some(key(42)),
                fields: Vec::new(),
                include_metadata: true,
                response_format: api::DocumentResponseFormat::Json.into(),
            })
            .await
            .expect("primary remains readable")
            .into_inner()
            .metadata
            .expect("metadata")
            .document_version,
        1
    );
    let mut queries = QueryServiceClient::connect(restarted.endpoint())
        .await
        .expect("queries");
    let quarantined = queries
        .execute_query(api::ExecuteQueryRequest {
            collection: "MaintenanceSearch".to_owned(),
            query: Vec::new(),
            expression: Some(equality("quarantine")),
            fields: Vec::new(),
            limit: 1_000,
            explain: false,
            cursor: String::new(),
            custom_predicate: None,
            consistency: 0,
            partial_result_policy: 0,
            topology_epoch: 0,
            response_format: api::DocumentResponseFormat::Json.into(),
        })
        .await
        .expect_err("secondary query fails closed");
    assert_eq!(quarantined.code(), tonic::Code::DataLoss);

    let mut collections = CollectionServiceClient::connect(restarted.endpoint())
        .await
        .expect("collections");
    let quarantined_status = collections
        .get_collection_status(api::GetCollectionStatusRequest {
            name: "MaintenanceSearch".to_owned(),
        })
        .await
        .expect("quarantined status")
        .into_inner();
    assert!(quarantined_status.secondary_quarantined);
    run_maintenance(
        &mut collections,
        api::StorageMaintenanceKind::RebuildSecondary,
    )
    .await;
    let rebuilt_status = collections
        .get_collection_status(api::GetCollectionStatusRequest {
            name: "MaintenanceSearch".to_owned(),
        })
        .await
        .expect("rebuilt status")
        .into_inner();
    assert!(!rebuilt_status.secondary_quarantined);
    assert_eq!(query_count(&restarted, "quarantine").await, 160);
    restarted.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn compaction_crash_boundaries_recover_one_complete_manifest_and_reclaim_orphans() {
    let _stress = STORAGE_STRESS_GUARD.lock().await;
    let mut faults = Vec::new();
    for kind in [
        "record",
        "primary_index",
        "document_table",
        "dictionary",
        "posting",
        "range",
    ] {
        for boundary in [
            "before_flush",
            "after_flush",
            "before_rename",
            "after_rename",
        ] {
            faults.push(format!("immutable_{kind}_{boundary}"));
        }
    }
    for boundary in [
        "before_flush",
        "after_flush",
        "before_rename",
        "after_rename",
    ] {
        faults.push(format!("storage_manifest_{boundary}"));
    }
    for fault in faults {
        let persistent = tempdir().expect("persistent data");
        let data_dir = persistent.path().join("data");
        let server = TestServer::start(options(data_dir.clone()))
            .await
            .expect("server");
        let mut documents = DocumentServiceClient::connect(server.endpoint())
            .await
            .expect("documents");
        for index in 0..80 {
            documents
                .put_document(api::PutDocumentRequest {
                    collection: "MaintenanceSearch".to_owned(),
                    document: Some(document(index, "crash")),
                    expiration: None,
                })
                .await
                .expect("put");
        }
        let mut collections = CollectionServiceClient::connect(server.endpoint())
            .await
            .expect("collections");
        run_maintenance(&mut collections, api::StorageMaintenanceKind::Compact).await;
        server.shutdown().await.expect("shutdown");

        let mut crash_options = options(data_dir.clone());
        crash_options
            .environment
            .insert("SROTARA_FAULT_INJECT".to_owned(), fault.clone());
        let mut crashing = TestServer::start(crash_options)
            .await
            .expect("crashing server");
        let mut collections = CollectionServiceClient::connect(crashing.endpoint())
            .await
            .expect("collections");
        collections
            .start_storage_maintenance(api::StartStorageMaintenanceRequest {
                collection: "MaintenanceSearch".to_owned(),
                kind: api::StorageMaintenanceKind::Compact as i32,
            })
            .await
            .expect("accepted crashing compaction");
        drop(collections);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let mut interval = tokio::time::interval(Duration::from_millis(10));
        loop {
            assert!(
                tokio::time::Instant::now() < deadline,
                "fault {fault} did not terminate server"
            );
            interval.tick().await;
            if crashing.try_wait().expect("crash status").is_some() {
                break;
            }
        }
        drop(crashing);

        let recovered = TestServer::start(options(data_dir.clone()))
            .await
            .unwrap_or_else(|error| panic!("fault {fault} recovery failed: {error}"));
        assert_eq!(query_count(&recovered, "crash").await, 80, "fault {fault}");
        let mut collections = CollectionServiceClient::connect(recovered.endpoint())
            .await
            .expect("collections");
        let status = collections
            .get_collection_status(api::GetCollectionStatusRequest {
                name: "MaintenanceSearch".to_owned(),
            })
            .await
            .expect("status")
            .into_inner();
        assert_eq!(status.sealed_generations, 1, "fault {fault}");
        recovered.shutdown().await.expect("shutdown");
        let interrupted_temporaries = walk_files(&data_dir)
            .into_iter()
            .filter(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with('.') && name.contains(".tmp-"))
            })
            .count();
        assert_eq!(interrupted_temporaries, 0, "fault {fault}");
    }
}

fn walk_files(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut pending = vec![root.to_path_buf()];
    let mut files = Vec::new();
    while let Some(directory) = pending.pop() {
        let Ok(entries) = fs::read_dir(directory) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.is_dir() {
                pending.push(path);
            } else {
                files.push(path);
            }
        }
    }
    files
}

#[tokio::test]
async fn disk_headroom_enters_read_only_keeps_reads_and_recovers_after_restart() {
    let persistent = tempdir().expect("persistent data");
    let data_dir = persistent.path().join("data");
    let initial = TestServer::start(options(data_dir.clone()))
        .await
        .expect("initial");
    let mut documents = DocumentServiceClient::connect(initial.endpoint())
        .await
        .expect("documents");
    documents
        .put_document(api::PutDocumentRequest {
            collection: "MaintenanceSearch".to_owned(),
            document: Some(document(1, "disk")),
            expiration: None,
        })
        .await
        .expect("initial put");
    initial.shutdown().await.expect("shutdown");

    let mut pressured_options = options(data_dir.clone());
    pressured_options.minimum_free_disk_bytes = 1024 * 1024 * 1024 * 1024;
    let pressured = TestServer::start(pressured_options)
        .await
        .expect("pressured server");
    let mut documents = DocumentServiceClient::connect(pressured.endpoint())
        .await
        .expect("documents");
    documents
        .get_document(api::GetDocumentRequest {
            collection: "MaintenanceSearch".to_owned(),
            key: Some(key(1)),
            fields: Vec::new(),
            include_metadata: true,
            response_format: api::DocumentResponseFormat::Json.into(),
        })
        .await
        .expect("primary read remains available");
    let rejected = documents
        .put_document(api::PutDocumentRequest {
            collection: "MaintenanceSearch".to_owned(),
            document: Some(document(2, "disk")),
            expiration: None,
        })
        .await
        .expect_err("disk pressure rejects write");
    assert_eq!(rejected.code(), tonic::Code::ResourceExhausted);
    let detail = api::ErrorDetail::decode(rejected.details()).expect("typed disk detail");
    assert_eq!(
        api::ErrorCode::try_from(detail.code).expect("disk code"),
        api::ErrorCode::DiskFull
    );
    let mut collections = CollectionServiceClient::connect(pressured.endpoint())
        .await
        .expect("collections");
    assert!(
        collections
            .get_collection_status(api::GetCollectionStatusRequest {
                name: "MaintenanceSearch".to_owned(),
            })
            .await
            .expect("status")
            .into_inner()
            .disk_pressure_read_only
    );
    pressured.shutdown().await.expect("shutdown");

    let recovered = TestServer::start(options(data_dir))
        .await
        .expect("recovered server");
    let mut documents = DocumentServiceClient::connect(recovered.endpoint())
        .await
        .expect("documents");
    documents
        .put_document(api::PutDocumentRequest {
            collection: "MaintenanceSearch".to_owned(),
            document: Some(document(2, "disk")),
            expiration: None,
        })
        .await
        .expect("writes recover with headroom");
    recovered.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn primary_corruption_fails_closed_before_server_readiness() {
    let persistent = tempdir().expect("persistent data");
    let data_dir = persistent.path().join("data");
    let server = TestServer::start(options(data_dir.clone()))
        .await
        .expect("server");
    let mut documents = DocumentServiceClient::connect(server.endpoint())
        .await
        .expect("documents");
    for index in 0..80 {
        documents
            .put_document(api::PutDocumentRequest {
                collection: "MaintenanceSearch".to_owned(),
                document: Some(document(index, "primary-corruption")),
                expiration: None,
            })
            .await
            .expect("put");
    }
    let mut collections = CollectionServiceClient::connect(server.endpoint())
        .await
        .expect("collections");
    run_maintenance(&mut collections, api::StorageMaintenanceKind::Compact).await;
    server.shutdown().await.expect("shutdown");
    corrupt_first_file(&data_dir, "primary-g").expect("corrupt primary");

    assert!(
        TestServer::start(options(data_dir)).await.is_err(),
        "authoritative primary corruption must prevent readiness"
    );
}

#[tokio::test]
async fn deletion_failure_is_reported_without_disabling_writes_and_retries_on_restart() {
    let persistent = tempdir().expect("persistent data");
    let data_dir = persistent.path().join("data");
    let mut injected = options(data_dir.clone());
    injected
        .environment
        .insert("SROTARA_RECLAIM_FAIL".to_owned(), "1".to_owned());
    let server = TestServer::start(injected).await.expect("server");
    let mut documents = DocumentServiceClient::connect(server.endpoint())
        .await
        .expect("documents");
    for index in 0..160 {
        documents
            .put_document(api::PutDocumentRequest {
                collection: "MaintenanceSearch".to_owned(),
                document: Some(document(index, "pending-delete")),
                expiration: None,
            })
            .await
            .expect("put");
    }
    let mut collections = CollectionServiceClient::connect(server.endpoint())
        .await
        .expect("collections");
    run_maintenance(&mut collections, api::StorageMaintenanceKind::Compact).await;
    let status = collections
        .get_collection_status(api::GetCollectionStatusRequest {
            name: "MaintenanceSearch".to_owned(),
        })
        .await
        .expect("status")
        .into_inner();
    assert!(status.pending_reclamation > 0);
    documents
        .put_document(api::PutDocumentRequest {
            collection: "MaintenanceSearch".to_owned(),
            document: Some(document(999, "pending-delete")),
            expiration: None,
        })
        .await
        .expect("pending deletion must not disable writes");
    server.shutdown().await.expect("shutdown");

    let recovered = TestServer::start(options(data_dir)).await.expect("restart");
    let mut collections = CollectionServiceClient::connect(recovered.endpoint())
        .await
        .expect("collections");
    assert_eq!(
        collections
            .get_collection_status(api::GetCollectionStatusRequest {
                name: "MaintenanceSearch".to_owned(),
            })
            .await
            .expect("status")
            .into_inner()
            .pending_reclamation,
        0
    );
    recovered.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn readers_continue_while_compaction_rewrites_and_retires_old_mappings() {
    let _stress = STORAGE_STRESS_GUARD.lock().await;
    let persistent = tempdir().expect("persistent data");
    let mut limited = options(persistent.path().join("data"));
    limited.compaction_io_bytes_per_second = 512 * 1024;
    let server = TestServer::start(limited).await.expect("server");
    let mut documents = DocumentServiceClient::connect(server.endpoint())
        .await
        .expect("documents");
    for index in 0..2_500 {
        documents
            .put_document(api::PutDocumentRequest {
                collection: "MaintenanceSearch".to_owned(),
                document: Some(document(index, "reader-pinned")),
                expiration: None,
            })
            .await
            .expect("put");
    }
    let mut maintenance_client = CollectionServiceClient::connect(server.endpoint())
        .await
        .expect("collections");
    let maintenance = tokio::spawn(async move {
        run_maintenance(
            &mut maintenance_client,
            api::StorageMaintenanceKind::Compact,
        )
        .await
    });
    let mut successful_reads = 0_usize;
    while !maintenance.is_finished() {
        assert_eq!(query_count(&server, "reader-pinned").await, 1_000);
        successful_reads += 1;
    }
    let operation = maintenance.await.expect("maintenance task");
    assert_eq!(operation.output_generations, 1);
    assert!(
        successful_reads >= 2,
        "readers should make progress during throttled compaction"
    );
    assert_eq!(query_count(&server, "reader-pinned").await, 1_000);
    server.shutdown().await.expect("shutdown");
}
