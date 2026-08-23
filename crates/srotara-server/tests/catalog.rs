use std::collections::BTreeMap;
use std::path::Path;

use futures_util::future::try_join_all;
use srotara_api::v1 as api;
use srotara_api::v1::collection_service_client::CollectionServiceClient;
use srotara_api::v1::document_service_client::DocumentServiceClient;
use srotara_catalog as catalog;
use srotara_testkit::{TestServer, TestServerOptions};
use tempfile::tempdir;
use tonic::{Code, Status};

fn api_definition(name: &str) -> api::CollectionDefinition {
    api::CollectionDefinition {
        name: name.to_owned(),
        schema_version: 1,
        expiration: Some(api::ExpirationPolicy {
            default_ttl_seconds: Some(3_600),
            max_ttl_seconds: Some(86_400),
            document_override: api::DocumentOverride::ShortenOnly as i32,
        }),
        fields: vec![
            api::FieldDefinition {
                name: "tags".to_owned(),
                value_type: api::ValueType::String as i32,
                cardinality: api::Cardinality::Array as i32,
                key: false,
                index: Some(api::IndexDefinition {
                    r#type: api::IndexType::String as i32,
                }),
                nullable: Some(true),
                precision: None,
                scale: None,
            },
            api::FieldDefinition {
                name: "id".to_owned(),
                value_type: api::ValueType::String as i32,
                cardinality: api::Cardinality::Scalar as i32,
                key: true,
                index: None,
                nullable: Some(false),
                precision: None,
                scale: None,
            },
            api::FieldDefinition {
                name: "price".to_owned(),
                value_type: api::ValueType::Decimal as i32,
                cardinality: api::Cardinality::Scalar as i32,
                key: false,
                index: Some(api::IndexDefinition {
                    r#type: api::IndexType::Numeric as i32,
                }),
                nullable: Some(false),
                precision: Some(18),
                scale: Some(2),
            },
            api::FieldDefinition {
                name: "released_on".to_owned(),
                value_type: api::ValueType::Date as i32,
                cardinality: api::Cardinality::Scalar as i32,
                key: false,
                index: Some(api::IndexDefinition {
                    r#type: api::IndexType::Date as i32,
                }),
                nullable: Some(true),
                precision: None,
                scale: None,
            },
            api::FieldDefinition {
                name: "updated_at".to_owned(),
                value_type: api::ValueType::Timestamp as i32,
                cardinality: api::Cardinality::Scalar as i32,
                key: false,
                index: Some(api::IndexDefinition {
                    r#type: api::IndexType::Timestamp as i32,
                }),
                nullable: Some(false),
                precision: None,
                scale: None,
            },
        ],
    }
}

fn yaml_definition(name: &str) -> catalog::CollectionDefinition {
    catalog::CollectionDefinition {
        name: name.to_owned(),
        schema_version: 1,
        expiration: catalog::ExpirationPolicy {
            default_ttl_seconds: Some(3_600),
            max_ttl_seconds: Some(86_400),
            document_override: catalog::DocumentOverride::ShortenOnly,
        },
        fields: vec![
            catalog::FieldDefinition {
                name: "updated_at".to_owned(),
                value_type: catalog::ValueType::Timestamp,
                cardinality: catalog::Cardinality::Scalar,
                key: false,
                index: Some(catalog::IndexDefinition {
                    index_type: catalog::IndexType::Timestamp,
                }),
                nullable: Some(false),
                precision: None,
                scale: None,
            },
            catalog::FieldDefinition {
                name: "released_on".to_owned(),
                value_type: catalog::ValueType::Date,
                cardinality: catalog::Cardinality::Scalar,
                key: false,
                index: Some(catalog::IndexDefinition {
                    index_type: catalog::IndexType::Date,
                }),
                nullable: Some(true),
                precision: None,
                scale: None,
            },
            catalog::FieldDefinition {
                name: "price".to_owned(),
                value_type: catalog::ValueType::Decimal,
                cardinality: catalog::Cardinality::Scalar,
                key: false,
                index: Some(catalog::IndexDefinition {
                    index_type: catalog::IndexType::Numeric,
                }),
                nullable: Some(false),
                precision: Some(18),
                scale: Some(2),
            },
            catalog::FieldDefinition {
                name: "id".to_owned(),
                value_type: catalog::ValueType::String,
                cardinality: catalog::Cardinality::Scalar,
                key: true,
                index: None,
                nullable: Some(false),
                precision: None,
                scale: None,
            },
            catalog::FieldDefinition {
                name: "tags".to_owned(),
                value_type: catalog::ValueType::String,
                cardinality: catalog::Cardinality::Array,
                key: false,
                index: Some(catalog::IndexDefinition {
                    index_type: catalog::IndexType::String,
                }),
                nullable: Some(true),
                precision: None,
                scale: None,
            },
        ],
    }
}

async fn collection_client(
    server: &TestServer,
) -> CollectionServiceClient<tonic::transport::Channel> {
    CollectionServiceClient::connect(server.endpoint())
        .await
        .expect("collection client connects")
}

async fn create(
    client: &mut CollectionServiceClient<tonic::transport::Channel>,
    name: &str,
    request: &str,
) -> Result<api::CollectionDescriptor, Status> {
    client
        .create_collection(api::CreateCollectionRequest {
            collection: Some(api_definition(name)),
            idempotency_key: request.to_owned(),
        })
        .await
        .map(|response| {
            response
                .into_inner()
                .collection
                .expect("collection response descriptor")
        })
}

#[tokio::test]
async fn grpc_catalog_lifecycle_persists_across_restart() {
    let data = tempdir().expect("persistent test data");
    let server = TestServer::start(TestServerOptions {
        data_dir: Some(data.path().to_path_buf()),
        ..TestServerOptions::default()
    })
    .await
    .expect("server starts");
    let mut client = collection_client(&server).await;

    let created = create(&mut client, "Products", "create-products-1")
        .await
        .expect("create succeeds");
    assert_eq!(created.schema_version, 1);
    assert_eq!(created.schema_fingerprint.len(), 32);
    assert_eq!(created.fields.len(), 5);
    assert_eq!(created.config_version, 1);
    assert_eq!(created.manifest_generation, 1);

    let retry = create(&mut client, "Products", "create-products-1")
        .await
        .expect("idempotent retry succeeds");
    assert_eq!(retry.collection_id, created.collection_id);
    assert_eq!(
        create(&mut client, "Products", "different-request")
            .await
            .expect_err("different request conflicts")
            .code(),
        Code::AlreadyExists
    );

    let page = client
        .list_collections(api::ListCollectionsRequest {
            page_size: 1,
            page_token: String::new(),
        })
        .await
        .expect("list")
        .into_inner();
    assert_eq!(page.collections.len(), 1);
    assert!(page.next_page_token.is_empty());

    let updated = client
        .update_collection_expiration(api::UpdateCollectionExpirationRequest {
            name: "Products".to_owned(),
            expected_config_version: 1,
            expiration: Some(api::ExpirationPolicy {
                default_ttl_seconds: Some(30),
                max_ttl_seconds: Some(300),
                document_override: api::DocumentOverride::Any as i32,
            }),
            idempotency_key: "expiration-1".to_owned(),
        })
        .await
        .expect("expiration update")
        .into_inner()
        .collection
        .expect("descriptor");
    assert_eq!(updated.config_version, 2);
    assert_eq!(updated.manifest_generation, 2);
    assert_eq!(
        client
            .update_collection_expiration(api::UpdateCollectionExpirationRequest {
                name: "Products".to_owned(),
                expected_config_version: 1,
                expiration: Some(api::ExpirationPolicy::default()),
                idempotency_key: "expiration-stale".to_owned(),
            })
            .await
            .expect_err("stale version conflicts")
            .code(),
        Code::Aborted
    );

    let status = client
        .get_collection_status(api::GetCollectionStatusRequest {
            name: "Products".to_owned(),
        })
        .await
        .expect("collection status")
        .into_inner();
    assert!(status.ready);
    assert_eq!(status.config_version, 2);
    let storage = client
        .get_storage_status(api::GetStorageStatusRequest {})
        .await
        .expect("storage status")
        .into_inner();
    assert_eq!(storage.storage_format_version, 1);
    assert_eq!(storage.collection_count, 1);
    assert!(storage.mapped_bytes > 0);
    server.shutdown().await.expect("first server stops");

    let restarted = TestServer::start(TestServerOptions {
        data_dir: Some(data.path().to_path_buf()),
        ..TestServerOptions::default()
    })
    .await
    .expect("server restarts");
    let mut restarted_client = collection_client(&restarted).await;
    let mut restarted_documents = DocumentServiceClient::connect(restarted.endpoint())
        .await
        .expect("document client connects");
    let persisted = restarted_client
        .get_collection(api::GetCollectionRequest {
            name: "Products".to_owned(),
        })
        .await
        .expect("persisted descriptor")
        .into_inner()
        .collection
        .expect("descriptor");
    assert_eq!(persisted.collection_id, created.collection_id);
    assert_eq!(persisted.config_version, 2);
    let update_retry = restarted_client
        .update_collection_expiration(api::UpdateCollectionExpirationRequest {
            name: "Products".to_owned(),
            expected_config_version: 1,
            expiration: Some(api::ExpirationPolicy {
                default_ttl_seconds: Some(30),
                max_ttl_seconds: Some(300),
                document_override: api::DocumentOverride::Any as i32,
            }),
            idempotency_key: "expiration-1".to_owned(),
        })
        .await
        .expect("expiration retry survives restart")
        .into_inner()
        .collection
        .expect("retry descriptor");
    assert_eq!(update_retry, persisted);

    let missing_request = api::GetDocumentRequest {
        collection: "Products".to_owned(),
        key: Some(api::PrimaryKey {
            value: Some(api::primary_key::Value::StringValue("missing".to_owned())),
        }),
        fields: Vec::new(),
        include_metadata: false,
        response_format: api::DocumentResponseFormat::Typed.into(),
    };
    let missing = restarted_documents
        .get_document(missing_request.clone())
        .await
        .expect_err("missing document warms the open collection cache");
    let missing_detail = <api::ErrorDetail as prost::Message>::decode(missing.details())
        .expect("typed missing-document detail");
    assert_eq!(missing_detail.code, api::ErrorCode::DocumentNotFound as i32);

    let operation = restarted_client
        .delete_collection(api::DeleteCollectionRequest {
            name: "Products".to_owned(),
            idempotency_key: "delete-products-1".to_owned(),
        })
        .await
        .expect("delete")
        .into_inner();
    let observed = restarted_client
        .get_collection_operation(api::GetCollectionOperationRequest {
            operation_id: operation.operation_id.clone(),
        })
        .await
        .expect("operation status")
        .into_inner();
    assert_eq!(observed.state, api::OperationState::Completed as i32);
    let deleted = restarted_documents
        .get_document(missing_request)
        .await
        .expect_err("deleted collection invalidates the open collection cache");
    let deleted_detail = <api::ErrorDetail as prost::Message>::decode(deleted.details())
        .expect("typed deleted-collection detail");
    assert_eq!(
        deleted_detail.code,
        api::ErrorCode::CollectionNotFound as i32
    );
    assert_eq!(
        restarted_client
            .get_collection(api::GetCollectionRequest {
                name: "Products".to_owned(),
            })
            .await
            .expect_err("deleted collection hidden")
            .code(),
        Code::NotFound
    );
    let operation_id = operation.operation_id.clone();
    restarted.shutdown().await.expect("restarted server stops");

    let after_delete = TestServer::start(TestServerOptions {
        data_dir: Some(data.path().to_path_buf()),
        ..TestServerOptions::default()
    })
    .await
    .expect("server restarts after delete");
    let mut after_delete_client = collection_client(&after_delete).await;
    let delete_retry = after_delete_client
        .delete_collection(api::DeleteCollectionRequest {
            name: "Products".to_owned(),
            idempotency_key: "delete-products-1".to_owned(),
        })
        .await
        .expect("delete retry survives restart")
        .into_inner();
    assert_eq!(delete_retry.operation_id, operation_id);
    let persisted_operation = after_delete_client
        .get_collection_operation(api::GetCollectionOperationRequest { operation_id })
        .await
        .expect("operation receipt survives restart")
        .into_inner();
    assert_eq!(
        persisted_operation.state,
        api::OperationState::Completed as i32
    );
    after_delete
        .shutdown()
        .await
        .expect("post-delete server stops");
}

#[tokio::test]
async fn yaml_and_grpc_normalization_produce_identical_fingerprints() {
    let server = TestServer::start(TestServerOptions {
        collections: vec![yaml_definition("YamlProducts")],
        ..TestServerOptions::default()
    })
    .await
    .expect("YAML collection starts");
    let mut client = collection_client(&server).await;
    let yaml = client
        .get_collection(api::GetCollectionRequest {
            name: "YamlProducts".to_owned(),
        })
        .await
        .expect("YAML descriptor")
        .into_inner()
        .collection
        .expect("descriptor");
    let grpc = create(&mut client, "GrpcProducts", "grpc-equivalent-1")
        .await
        .expect("gRPC descriptor");
    assert_eq!(yaml.schema_fingerprint, grpc.schema_fingerprint);
    assert_eq!(yaml.fields, grpc.fields);
    server.shutdown().await.expect("server stops");
}

#[tokio::test]
async fn invalid_collection_and_schema_inputs_fail_before_publication() {
    let server = TestServer::start(TestServerOptions::default())
        .await
        .expect("server starts");
    let mut client = collection_client(&server).await;

    let mut invalid = Vec::new();
    let mut traversal = api_definition("../escape");
    invalid.push(&mut traversal);
    let mut no_key = api_definition("NoKey");
    for field in &mut no_key.fields {
        field.key = false;
    }
    invalid.push(&mut no_key);
    let mut multiple_keys = api_definition("ManyKeys");
    multiple_keys.fields[0].key = true;
    invalid.push(&mut multiple_keys);
    let mut array_key = api_definition("ArrayKey");
    array_key.fields[1].cardinality = api::Cardinality::Array as i32;
    invalid.push(&mut array_key);
    let mut invalid_decimal = api_definition("BadDecimal");
    invalid_decimal.fields[2].scale = Some(19);
    invalid.push(&mut invalid_decimal);
    let mut invalid_index = api_definition("BadIndex");
    invalid_index.fields[3].index = Some(api::IndexDefinition {
        r#type: api::IndexType::Numeric as i32,
    });
    invalid.push(&mut invalid_index);

    for (index, definition) in invalid.into_iter().enumerate() {
        let error = client
            .create_collection(api::CreateCollectionRequest {
                collection: Some(definition.clone()),
                idempotency_key: format!("invalid-{index}"),
            })
            .await
            .expect_err("invalid schema rejected");
        assert_eq!(error.code(), Code::InvalidArgument);
    }

    let storage = client
        .get_storage_status(api::GetStorageStatusRequest {})
        .await
        .expect("storage status")
        .into_inner();
    assert_eq!(storage.collection_count, 0);
    server.shutdown().await.expect("server stops");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_catalog_mutations_are_isolated_and_version_checked() {
    let server = TestServer::start(TestServerOptions::default())
        .await
        .expect("server starts");
    let client = collection_client(&server).await;
    let creates = (0..32).map(|index| {
        let mut client = client.clone();
        async move {
            create(
                &mut client,
                &format!("Concurrent{index:03}"),
                &format!("create-{index:03}"),
            )
            .await
        }
    });
    let created = try_join_all(creates).await.expect("parallel creates");
    assert_eq!(created.len(), 32);

    let mut left = client.clone();
    let mut right = client.clone();
    let first = left.update_collection_expiration(api::UpdateCollectionExpirationRequest {
        name: "Concurrent000".to_owned(),
        expected_config_version: 1,
        expiration: Some(api::ExpirationPolicy {
            default_ttl_seconds: Some(10),
            max_ttl_seconds: Some(20),
            document_override: api::DocumentOverride::Any as i32,
        }),
        idempotency_key: "concurrent-update-left".to_owned(),
    });
    let second = right.update_collection_expiration(api::UpdateCollectionExpirationRequest {
        name: "Concurrent000".to_owned(),
        expected_config_version: 1,
        expiration: Some(api::ExpirationPolicy {
            default_ttl_seconds: Some(11),
            max_ttl_seconds: Some(21),
            document_override: api::DocumentOverride::Any as i32,
        }),
        idempotency_key: "concurrent-update-right".to_owned(),
    });
    let (left_result, right_result) = tokio::join!(first, second);
    assert_ne!(left_result.is_ok(), right_result.is_ok());
    let error = left_result
        .err()
        .or_else(|| right_result.err())
        .expect("one conflict");
    assert_eq!(error.code(), Code::Aborted);

    let deletes = (0..32).map(|index| {
        let mut client = client.clone();
        async move {
            client
                .delete_collection(api::DeleteCollectionRequest {
                    name: format!("Concurrent{index:03}"),
                    idempotency_key: format!("delete-{index:03}"),
                })
                .await
        }
    });
    try_join_all(deletes).await.expect("parallel deletes");
    assert_eq!(
        client
            .clone()
            .get_storage_status(api::GetStorageStatusRequest {})
            .await
            .expect("storage status")
            .into_inner()
            .collection_count,
        0
    );
    server.shutdown().await.expect("server stops");
}

#[tokio::test]
async fn catalog_publication_faults_recover_old_or_new_complete_generation() {
    for (fault, should_exist) in [
        ("manifest_before_flush", false),
        ("manifest_after_flush", false),
        ("manifest_before_rename", false),
        ("manifest_after_rename", false),
        ("catalog_before_flush", false),
        ("catalog_after_flush", false),
        ("catalog_before_rename", false),
        ("catalog_after_rename", true),
    ] {
        let data = tempdir().expect("persistent data");
        let initialized = TestServer::start(TestServerOptions {
            data_dir: Some(data.path().to_path_buf()),
            ..TestServerOptions::default()
        })
        .await
        .expect("initialize empty catalog");
        initialized.shutdown().await.expect("initializer stops");

        let mut environment = BTreeMap::new();
        environment.insert("SROTARA_FAULT_INJECT".to_owned(), fault.to_owned());
        let crashed = TestServer::start(TestServerOptions {
            data_dir: Some(data.path().to_path_buf()),
            collections: vec![yaml_definition("CrashBoundary")],
            environment,
            ..TestServerOptions::default()
        })
        .await;
        assert!(crashed.is_err(), "fault {fault} must terminate startup");

        let recovered = TestServer::start(TestServerOptions {
            data_dir: Some(data.path().to_path_buf()),
            ..TestServerOptions::default()
        })
        .await
        .expect("catalog recovers");
        let mut client = collection_client(&recovered).await;
        let result = client
            .get_collection(api::GetCollectionRequest {
                name: "CrashBoundary".to_owned(),
            })
            .await;
        assert_eq!(result.is_ok(), should_exist, "fault={fault}");
        recovered.shutdown().await.expect("recovered server stops");
    }
}

#[tokio::test]
async fn interrupted_delete_recovers_visible_or_hidden_complete_state() {
    for (fault, should_exist) in [
        ("catalog_before_flush", true),
        ("catalog_after_flush", true),
        ("catalog_before_rename", true),
        ("catalog_after_rename", false),
    ] {
        let data = tempdir().expect("persistent delete data");
        let initialized = TestServer::start(TestServerOptions {
            data_dir: Some(data.path().to_path_buf()),
            collections: vec![yaml_definition("DeleteCrashBoundary")],
            ..TestServerOptions::default()
        })
        .await
        .expect("initialize collection");
        initialized.shutdown().await.expect("initializer stops");

        let mut environment = BTreeMap::new();
        environment.insert("SROTARA_FAULT_INJECT".to_owned(), fault.to_owned());
        let mut crashed = TestServer::start(TestServerOptions {
            data_dir: Some(data.path().to_path_buf()),
            environment,
            ..TestServerOptions::default()
        })
        .await
        .expect("faulted server reaches readiness");
        let mut client = collection_client(&crashed).await;
        assert!(
            client
                .delete_collection(api::DeleteCollectionRequest {
                    name: "DeleteCrashBoundary".to_owned(),
                    idempotency_key: format!("delete-crash-{fault}"),
                })
                .await
                .is_err(),
            "faulted delete must lose its connection"
        );
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        loop {
            if crashed.try_wait().expect("poll crashed server").is_some() {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "faulted delete server did not exit"
            );
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        drop(crashed);

        let recovered = TestServer::start(TestServerOptions {
            data_dir: Some(data.path().to_path_buf()),
            ..TestServerOptions::default()
        })
        .await
        .expect("delete state recovers");
        let mut client = collection_client(&recovered).await;
        let result = client
            .get_collection(api::GetCollectionRequest {
                name: "DeleteCrashBoundary".to_owned(),
            })
            .await;
        assert_eq!(result.is_ok(), should_exist, "fault={fault}");
        recovered.shutdown().await.expect("recovered server stops");
    }
}

#[tokio::test]
async fn published_catalog_or_referenced_manifest_corruption_fails_closed() {
    let catalog_data = tempdir().expect("catalog corruption data");
    let server = TestServer::start(TestServerOptions {
        data_dir: Some(catalog_data.path().to_path_buf()),
        collections: vec![yaml_definition("CorruptCatalog")],
        ..TestServerOptions::default()
    })
    .await
    .expect("server starts");
    server.shutdown().await.expect("server stops");
    let catalog_path = highest_file(&catalog_data.path().join("catalog"), "catalog-g");
    let mut bytes = std::fs::read(&catalog_path).expect("read catalog");
    let payload_byte = 96;
    bytes[payload_byte] ^= 0x40;
    std::fs::write(&catalog_path, bytes).expect("write corrupt catalog");
    assert!(
        TestServer::start(TestServerOptions {
            data_dir: Some(catalog_data.path().to_path_buf()),
            ..TestServerOptions::default()
        })
        .await
        .is_err(),
        "catalog corruption must block readiness"
    );

    let manifest_data = tempdir().expect("manifest corruption data");
    let server = TestServer::start(TestServerOptions {
        data_dir: Some(manifest_data.path().to_path_buf()),
        collections: vec![yaml_definition("MissingManifest")],
        ..TestServerOptions::default()
    })
    .await
    .expect("server starts");
    server.shutdown().await.expect("server stops");
    let collections = manifest_data.path().join("collections");
    let collection_dir = std::fs::read_dir(&collections)
        .expect("collection directory")
        .next()
        .expect("one collection")
        .expect("directory entry")
        .path();
    let manifest = highest_file(&collection_dir, "manifest-g");
    std::fs::remove_file(manifest).expect("remove referenced manifest");
    assert!(
        TestServer::start(TestServerOptions {
            data_dir: Some(manifest_data.path().to_path_buf()),
            ..TestServerOptions::default()
        })
        .await
        .is_err(),
        "missing manifest must block readiness"
    );
}

fn highest_file(directory: &Path, prefix: &str) -> std::path::PathBuf {
    let mut paths = std::fs::read_dir(directory)
        .expect("read generation directory")
        .map(|entry| entry.expect("directory entry").path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with(prefix) && name.ends_with(".srt"))
        })
        .collect::<Vec<_>>();
    paths.sort_unstable();
    paths.pop().expect("one generation file")
}
