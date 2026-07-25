use std::collections::BTreeSet;
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};

use serde_json::Value;
use srotara_api::v1 as api;
use srotara_api::v1::document_service_client::DocumentServiceClient;
use srotara_api::v1::query_service_client::QueryServiceClient;
use srotara_catalog as catalog;
use srotara_testkit::{TestServer, TestServerOptions};
use tempfile::tempdir;

fn definition() -> catalog::CollectionDefinition {
    use catalog::{
        Cardinality as C, FieldDefinition as F, IndexDefinition, IndexType, ValueType as T,
    };
    let indexed = |name: &str, value_type: T, cardinality: C, index_type: IndexType, nullable| F {
        name: name.to_owned(),
        value_type,
        cardinality,
        key: false,
        index: Some(IndexDefinition { index_type }),
        nullable: Some(nullable),
        precision: None,
        scale: None,
    };
    catalog::CollectionDefinition {
        name: "Searchable".to_owned(),
        schema_version: 1,
        expiration: catalog::ExpirationPolicy::default(),
        fields: vec![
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
            indexed("category", T::String, C::Scalar, IndexType::String, false),
            indexed("score", T::Int64, C::Scalar, IndexType::Numeric, false),
            indexed("tags", T::String, C::Array, IndexType::String, false),
            indexed("optional", T::String, C::Scalar, IndexType::String, true),
        ],
    }
}

fn equals(field: &str, kind: api::field_value::Kind) -> api::QueryExpression {
    api::QueryExpression {
        node: Some(api::query_expression::Node::Equals(
            api::EqualityPredicate {
                field: field.to_owned(),
                value: Some(api::FieldValue { kind: Some(kind) }),
            },
        )),
    }
}

fn and(children: Vec<api::QueryExpression>) -> api::QueryExpression {
    api::QueryExpression {
        node: Some(api::query_expression::Node::And(api::QueryAnd { children })),
    }
}

fn or(children: Vec<api::QueryExpression>) -> api::QueryExpression {
    api::QueryExpression {
        node: Some(api::query_expression::Node::Or(api::QueryOr { children })),
    }
}

fn not(child: api::QueryExpression) -> api::QueryExpression {
    api::QueryExpression {
        node: Some(api::query_expression::Node::Not(Box::new(api::QueryNot {
            child: Some(Box::new(child)),
        }))),
    }
}

fn document(index: usize, category: &str, tags: &[&str], optional: Option<&str>) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "id": format!("record-{index:04}"),
        "category": category,
        "score": i64::try_from(index % 10).expect("small score"),
        "tags": tags,
        "optional": optional,
    }))
    .expect("JSON")
}

#[allow(deprecated)]
async fn execute(
    client: &mut QueryServiceClient<tonic::transport::Channel>,
    expression: api::QueryExpression,
) -> api::QueryResponse {
    client
        .execute_query(api::ExecuteQueryRequest {
            collection: "Searchable".to_owned(),
            query: Vec::new(),
            expression: Some(expression),
            fields: vec!["category".to_owned()],
            limit: 1_000,
            explain: true,
        })
        .await
        .expect("query")
        .into_inner()
}

fn ids(response: &api::QueryResponse) -> BTreeSet<String> {
    response
        .documents
        .iter()
        .map(|bytes| {
            serde_json::from_slice::<Value>(bytes)
                .expect("result JSON")
                .get("id")
                .and_then(Value::as_str)
                .expect("projected primary key")
                .to_owned()
        })
        .collect()
}

#[tokio::test]
async fn real_server_equality_arrays_null_boolean_stale_postings_and_restart() {
    let data = tempdir().expect("persistent data");
    let options = TestServerOptions {
        data_dir: Some(data.path().to_path_buf()),
        collections: vec![definition()],
        recovery_log_bytes: 64 * 1024,
        primary_delta_bytes: 64 * 1024,
        ..TestServerOptions::default()
    };
    let server = TestServer::start(options.clone()).await.expect("start");
    let mut documents = DocumentServiceClient::connect(server.endpoint())
        .await
        .expect("documents");
    for index in 0..300 {
        let category = if index % 2 == 0 { "even" } else { "odd" };
        documents
            .put_document(api::PutDocumentRequest {
                collection: "Searchable".to_owned(),
                document: Some(api::DocumentInput {
                    representation: Some(api::document_input::Representation::Json(document(
                        index,
                        category,
                        &[
                            "shared",
                            "shared",
                            if index % 5 == 0 { "fifth" } else { "other" },
                        ],
                        (index % 3 != 0).then_some("present"),
                    ))),
                }),
                expiration: None,
            })
            .await
            .expect("put");
    }
    documents
        .put_document(api::PutDocumentRequest {
            collection: "Searchable".to_owned(),
            document: Some(api::DocumentInput {
                representation: Some(api::document_input::Representation::Json(document(
                    0,
                    "odd",
                    &["replacement"],
                    Some("present"),
                ))),
            }),
            expiration: None,
        })
        .await
        .expect("replace");
    documents
        .delete_document(api::DeleteDocumentRequest {
            collection: "Searchable".to_owned(),
            key: Some(api::PrimaryKey {
                value: Some(api::primary_key::Value::StringValue(
                    "record-0002".to_owned(),
                )),
            }),
        })
        .await
        .expect("delete");
    server.shutdown().await.expect("shutdown");

    let server = TestServer::start(options).await.expect("restart");
    let mut queries = QueryServiceClient::connect(server.endpoint())
        .await
        .expect("queries");
    let even = equals(
        "category",
        api::field_value::Kind::StringValue("even".to_owned()),
    );
    let shared = equals(
        "tags",
        api::field_value::Kind::StringValue("shared".to_owned()),
    );
    let result = execute(&mut queries, and(vec![even.clone(), shared])).await;
    assert_eq!(result.documents.len(), 148);
    let explain = result.explain.expect("explain");
    assert!(explain.immutable_posting_lookups >= 2);
    assert_eq!(explain.returned_documents, 148);

    let boolean = execute(
        &mut queries,
        or(vec![
            not(even),
            equals("score", api::field_value::Kind::Int64Value(7)),
        ]),
    )
    .await;
    let boolean_ids = ids(&boolean);
    assert_eq!(boolean_ids.len(), 151);
    assert!(boolean_ids.contains("record-0000"));
    assert!(!boolean_ids.contains("record-0002"));

    let nulls = execute(
        &mut queries,
        equals(
            "optional",
            api::field_value::Kind::NullValue(api::NullValue::Null as i32),
        ),
    )
    .await;
    assert_eq!(nulls.documents.len(), 99);
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
#[allow(deprecated)]
async fn corrupt_sealed_dictionary_quarantines_collection_fail_closed() {
    let data = tempdir().expect("persistent data");
    let options = TestServerOptions {
        data_dir: Some(data.path().to_path_buf()),
        collections: vec![definition()],
        recovery_log_bytes: 64 * 1024,
        primary_delta_bytes: 64 * 1024,
        ..TestServerOptions::default()
    };
    let server = TestServer::start(options.clone()).await.expect("start");
    let mut documents = DocumentServiceClient::connect(server.endpoint())
        .await
        .expect("documents");
    for index in 0..400 {
        documents
            .put_document(api::PutDocumentRequest {
                collection: "Searchable".to_owned(),
                document: Some(api::DocumentInput {
                    representation: Some(api::document_input::Representation::Json(document(
                        index,
                        "category",
                        &["tag"],
                        None,
                    ))),
                }),
                expiration: None,
            })
            .await
            .expect("put");
    }
    server.shutdown().await.expect("shutdown");
    let collection = std::fs::read_dir(data.path().join("collections"))
        .expect("collections")
        .next()
        .expect("collection")
        .expect("entry")
        .path()
        .join("documents");
    let dictionary = std::fs::read_dir(collection)
        .expect("document files")
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("dictionary-g"))
        })
        .expect("sealed dictionary");
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(dictionary)
        .expect("dictionary");
    file.seek(SeekFrom::Start(144)).expect("seek");
    let mut byte = [0_u8; 1];
    file.read_exact(&mut byte).expect("read");
    byte[0] ^= 0x80;
    file.seek(SeekFrom::Start(144)).expect("seek");
    file.write_all(&byte).expect("write");
    file.sync_all().expect("sync");
    let server = TestServer::start(options)
        .await
        .expect("healthy process starts");
    let mut queries = QueryServiceClient::connect(server.endpoint())
        .await
        .expect("queries");
    let error = queries
        .execute_query(api::ExecuteQueryRequest {
            collection: "Searchable".to_owned(),
            query: Vec::new(),
            expression: Some(equals(
                "category",
                api::field_value::Kind::StringValue("category".to_owned()),
            )),
            fields: Vec::new(),
            limit: 100,
            explain: false,
        })
        .await
        .expect_err("quarantined collection");
    assert_eq!(error.code(), tonic::Code::DataLoss);
    server.shutdown().await.expect("shutdown");
}
