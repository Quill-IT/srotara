use std::collections::BTreeMap;
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};
use std::sync::Arc;

use futures_util::StreamExt;
use futures_util::future::try_join_all;
use serde_json::Value;
use srotara_api::v1 as api;
use srotara_api::v1::document_service_client::DocumentServiceClient;
use srotara_catalog as catalog;
use srotara_testkit::{TestServer, TestServerOptions};
use tempfile::tempdir;
use tokio_stream::iter;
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
    restarted.shutdown().await.expect("restart shutdown");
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
