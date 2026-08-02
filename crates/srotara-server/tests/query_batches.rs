use std::collections::BTreeMap;

use srotara_api::v1 as api;
use srotara_api::v1::collection_service_client::CollectionServiceClient;
use srotara_api::v1::document_service_client::DocumentServiceClient;
use srotara_api::v1::query_service_client::QueryServiceClient;
use srotara_catalog as catalog;
use srotara_testkit::{TestServer, TestServerOptions};

fn definition() -> catalog::CollectionDefinition {
    use catalog::{Cardinality, FieldDefinition, IndexDefinition, IndexType, ValueType};
    catalog::CollectionDefinition {
        name: "BatchSearch".to_owned(),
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
        ],
    }
}

fn equality(field: &str, value: api::field_value::Kind) -> api::QueryExpression {
    api::QueryExpression {
        node: Some(api::query_expression::Node::Equals(
            api::EqualityPredicate {
                field: field.to_owned(),
                value: Some(api::FieldValue { kind: Some(value) }),
            },
        )),
    }
}

fn range(lower: i64, upper: i64) -> api::QueryExpression {
    let bound = |value| api::QueryBound {
        value: Some(api::FieldValue {
            kind: Some(api::field_value::Kind::Int64Value(value)),
        }),
        inclusive: true,
    };
    api::QueryExpression {
        node: Some(api::query_expression::Node::Range(api::RangePredicate {
            field: "score".to_owned(),
            lower: Some(bound(lower)),
            upper: Some(bound(upper)),
        })),
    }
}

#[allow(deprecated)]
fn item(
    query_id: &str,
    deduplication_key: &str,
    expression: Option<api::QueryExpression>,
    limit: u32,
    timeout_ms: u64,
) -> api::QueryBatchItem {
    api::QueryBatchItem {
        query_id: query_id.to_owned(),
        query: Some(api::ExecuteQueryRequest {
            collection: "BatchSearch".to_owned(),
            query: Vec::new(),
            expression,
            fields: vec!["group".to_owned()],
            limit,
            explain: true,
            cursor: String::new(),
            custom_predicate: None,
            consistency: 0,
            partial_result_policy: 0,
            topology_epoch: 0,
            response_format: api::DocumentResponseFormat::Json.into(),
        }),
        timeout_ms,
        deduplication_key: deduplication_key.to_owned(),
    }
}

async fn populated_server(records: usize) -> TestServer {
    let server = TestServer::start(TestServerOptions {
        collections: vec![definition()],
        recovery_log_bytes: 4 * 1024 * 1024,
        primary_delta_bytes: 4 * 1024 * 1024,
        ..TestServerOptions::default()
    })
    .await
    .expect("server");
    let mut documents = DocumentServiceClient::connect(server.endpoint())
        .await
        .expect("documents");
    for index in 0..records {
        documents
            .put_document(api::PutDocumentRequest {
                collection: "BatchSearch".to_owned(),
                document: Some(api::DocumentInput {
                    representation: Some(api::document_input::Representation::Json(
                        serde_json::to_vec(&serde_json::json!({
                            "id": format!("record-{index:05}"),
                            "group": format!("group-{:02}", index % 10),
                            "score": index,
                        }))
                        .expect("JSON"),
                    )),
                }),
                expiration: None,
            })
            .await
            .expect("put");
    }
    server
}

#[tokio::test]
async fn correlated_batch_query_returns_typed_documents_without_json() {
    let server = populated_server(20).await;
    let mut queries = QueryServiceClient::connect(server.endpoint())
        .await
        .expect("queries");
    let mut query = item(
        "typed",
        "typed-retry",
        Some(equality(
            "group",
            api::field_value::Kind::StringValue("group-01".to_owned()),
        )),
        20,
        30_000,
    );
    query.query.as_mut().expect("query").response_format =
        api::DocumentResponseFormat::Typed.into();
    let mut stream = queries
        .execute_query_batch(api::ExecuteQueryBatchRequest {
            batch_id: "typed-batch".to_owned(),
            queries: vec![query],
            max_parallelism: 1,
        })
        .await
        .expect("typed batch")
        .into_inner();
    let mut typed_documents = Vec::new();
    while let Some(chunk) = stream.message().await.expect("chunk") {
        assert!(chunk.error.is_none());
        let response = chunk.response.expect("response");
        assert!(response.documents.is_empty());
        typed_documents.extend(response.typed_documents);
        if chunk.completed {
            break;
        }
    }
    assert_eq!(typed_documents.len(), 2);
    assert!(typed_documents.iter().all(|document| {
        document
            .fields
            .iter()
            .any(|field| field.name == "id" && field.value.is_some())
    }));
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
#[allow(deprecated)]
async fn correlated_batch_streams_completion_order_chunks_errors_and_metrics() {
    let server = populated_server(2_000).await;
    let mut queries = QueryServiceClient::connect(server.endpoint())
        .await
        .expect("queries");
    let mut stream = queries
        .execute_query_batch(api::ExecuteQueryBatchRequest {
            batch_id: "batch-main".to_owned(),
            queries: vec![
                item(
                    "slow-wide",
                    "retry-slow",
                    Some(range(0, 1_999)),
                    2_000,
                    30_000,
                ),
                item(
                    "fast-one",
                    "retry-fast",
                    Some(equality("score", api::field_value::Kind::Int64Value(1_337))),
                    10,
                    30_000,
                ),
                item("invalid", "retry-invalid", None, 10, 30_000),
                item(
                    "empty",
                    "retry-empty",
                    Some(equality(
                        "group",
                        api::field_value::Kind::StringValue("absent".to_owned()),
                    )),
                    10,
                    30_000,
                ),
            ],
            max_parallelism: 4,
        })
        .await
        .expect("batch")
        .into_inner();
    let mut received = Vec::new();
    while let Some(message) = stream.message().await.expect("stream message") {
        received.push(message);
    }
    let fast_position = received
        .iter()
        .position(|message| message.query_id == "fast-one")
        .expect("fast result");
    let slow_position = received
        .iter()
        .position(|message| message.query_id == "slow-wide")
        .expect("slow result");
    assert!(fast_position < slow_position);
    assert!(
        received
            .iter()
            .all(|message| message.batch_id == "batch-main")
    );

    let mut by_query = BTreeMap::<String, Vec<&api::QueryBatchResponse>>::new();
    for message in &received {
        by_query
            .entry(message.query_id.clone())
            .or_default()
            .push(message);
    }
    assert_eq!(by_query["fast-one"].len(), 1);
    assert_eq!(
        by_query["fast-one"][0]
            .response
            .as_ref()
            .expect("fast response")
            .documents
            .len(),
        1
    );
    let wide = &by_query["slow-wide"];
    assert_eq!(wide.len(), 8);
    assert_eq!(
        wide.iter()
            .map(|chunk| chunk.chunk_sequence)
            .collect::<Vec<_>>(),
        (0..8).collect::<Vec<_>>()
    );
    assert!(wide.last().expect("last wide chunk").completed);
    assert!(wide[..wide.len() - 1].iter().all(|chunk| !chunk.completed));
    assert_eq!(
        wide.iter()
            .map(|chunk| {
                chunk
                    .response
                    .as_ref()
                    .expect("wide response")
                    .documents
                    .len()
            })
            .sum::<usize>(),
        2_000
    );
    assert!(wide.iter().all(|chunk| {
        chunk.deduplication_key == "retry-slow"
            && chunk.query_fingerprint == wide[0].query_fingerprint
            && chunk.query_fingerprint.len() == 32
    }));
    assert_eq!(
        api::ErrorCode::try_from(
            by_query["invalid"][0]
                .error
                .as_ref()
                .expect("invalid error")
                .code
        )
        .expect("typed error"),
        api::ErrorCode::InvalidArgument
    );
    let empty = by_query["empty"][0];
    assert!(empty.completed);
    assert!(
        empty
            .response
            .as_ref()
            .expect("empty response")
            .documents
            .is_empty()
    );

    let unary = queries
        .execute_query(api::ExecuteQueryRequest {
            collection: "BatchSearch".to_owned(),
            query: Vec::new(),
            expression: Some(equality("score", api::field_value::Kind::Int64Value(1_337))),
            fields: vec!["group".to_owned()],
            limit: 10,
            explain: true,
            cursor: String::new(),
            custom_predicate: None,
            consistency: 0,
            partial_result_policy: 0,
            topology_epoch: 0,
            response_format: api::DocumentResponseFormat::Json.into(),
        })
        .await
        .expect("unary")
        .into_inner();
    assert_eq!(
        unary.documents,
        by_query["fast-one"][0]
            .response
            .as_ref()
            .expect("fast response")
            .documents
    );

    let mut collections = CollectionServiceClient::connect(server.endpoint())
        .await
        .expect("collections");
    let metrics = collections
        .get_storage_status(api::GetStorageStatusRequest {})
        .await
        .expect("metrics")
        .into_inner();
    assert_eq!(metrics.query_batches_total, 1);
    assert_eq!(metrics.batch_queries_total, 4);
    assert_eq!(metrics.batch_query_failures_total, 1);
    assert_eq!(metrics.batch_queries_in_flight, 0);
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
#[allow(deprecated)]
async fn batch_admission_deadlines_disconnect_and_unary_fairness_are_bounded() {
    let server = populated_server(1_000).await;
    let mut queries = QueryServiceClient::connect(server.endpoint())
        .await
        .expect("queries");
    let duplicate = queries
        .execute_query_batch(api::ExecuteQueryBatchRequest {
            batch_id: "duplicate".to_owned(),
            queries: vec![
                item("same", "retry-1", Some(range(0, 999)), 1_000, 30_000),
                item("same", "retry-2", Some(range(0, 999)), 1_000, 30_000),
            ],
            max_parallelism: 2,
        })
        .await
        .expect_err("duplicate query ID");
    assert_eq!(duplicate.code(), tonic::Code::InvalidArgument);

    let invalid_cases = vec![
        api::ExecuteQueryBatchRequest {
            batch_id: String::new(),
            queries: vec![item("valid", "retry-valid", Some(range(0, 9)), 10, 30_000)],
            max_parallelism: 1,
        },
        api::ExecuteQueryBatchRequest {
            batch_id: "missing-query-id".to_owned(),
            queries: vec![item("", "retry-missing", Some(range(0, 9)), 10, 30_000)],
            max_parallelism: 1,
        },
        api::ExecuteQueryBatchRequest {
            batch_id: "oversized-query-id".to_owned(),
            queries: vec![item(
                &"q".repeat(129),
                "retry-oversized",
                Some(range(0, 9)),
                10,
                30_000,
            )],
            max_parallelism: 1,
        },
        api::ExecuteQueryBatchRequest {
            batch_id: "duplicate-retry".to_owned(),
            queries: vec![
                item("first", "same-retry", Some(range(0, 9)), 10, 30_000),
                item("second", "same-retry", Some(range(0, 9)), 10, 30_000),
            ],
            max_parallelism: 2,
        },
        api::ExecuteQueryBatchRequest {
            batch_id: "parallelism-overflow".to_owned(),
            queries: vec![item("valid", "retry-valid", Some(range(0, 9)), 10, 30_000)],
            max_parallelism: u32::MAX,
        },
        api::ExecuteQueryBatchRequest {
            batch_id: "batch-overflow".to_owned(),
            queries: (0..257)
                .map(|index| {
                    item(
                        &format!("overflow-{index}"),
                        &format!("retry-overflow-{index}"),
                        Some(range(0, 9)),
                        10,
                        30_000,
                    )
                })
                .collect(),
            max_parallelism: 1,
        },
    ];
    for invalid in invalid_cases {
        let status = queries
            .execute_query_batch(invalid)
            .await
            .expect_err("invalid batch admission");
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
    }

    let mut deadline_stream = queries
        .execute_query_batch(api::ExecuteQueryBatchRequest {
            batch_id: "deadline".to_owned(),
            queries: vec![item(
                "deadline-item",
                "retry-deadline",
                Some(range(0, 999)),
                1_000,
                1,
            )],
            max_parallelism: 1,
        })
        .await
        .expect("deadline batch")
        .into_inner();
    let deadline = deadline_stream
        .message()
        .await
        .expect("deadline message")
        .expect("deadline result");
    assert_eq!(
        api::ErrorCode::try_from(deadline.error.expect("deadline error").code)
            .expect("typed deadline"),
        api::ErrorCode::DeadlineExceeded
    );

    let mut disconnect = queries
        .execute_query_batch(api::ExecuteQueryBatchRequest {
            batch_id: "disconnect".to_owned(),
            queries: (0..16)
                .map(|index| {
                    item(
                        &format!("query-{index}"),
                        &format!("retry-{index}"),
                        Some(range(0, 999)),
                        1_000,
                        30_000,
                    )
                })
                .collect(),
            max_parallelism: 16,
        })
        .await
        .expect("disconnect batch")
        .into_inner();
    disconnect
        .message()
        .await
        .expect("first result")
        .expect("one result");
    drop(disconnect);

    let mut documents = DocumentServiceClient::connect(server.endpoint())
        .await
        .expect("documents");
    documents
        .put_document(api::PutDocumentRequest {
            collection: "BatchSearch".to_owned(),
            document: Some(api::DocumentInput {
                representation: Some(api::document_input::Representation::Json(
                    serde_json::to_vec(&serde_json::json!({
                        "id": "fairness-write",
                        "group": "group-fairness",
                        "score": -1,
                    }))
                    .expect("JSON"),
                )),
            }),
            expiration: None,
        })
        .await
        .expect("ingestion remains fair");

    let unary = queries
        .execute_query(api::ExecuteQueryRequest {
            collection: "BatchSearch".to_owned(),
            query: Vec::new(),
            expression: Some(equality("score", api::field_value::Kind::Int64Value(42))),
            fields: Vec::new(),
            limit: 10,
            explain: false,
            cursor: String::new(),
            custom_predicate: None,
            consistency: 0,
            partial_result_policy: 0,
            topology_epoch: 0,
            response_format: api::DocumentResponseFormat::Json.into(),
        })
        .await
        .expect("unary remains fair")
        .into_inner();
    assert_eq!(unary.documents.len(), 1);

    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let mut collections = CollectionServiceClient::connect(server.endpoint())
        .await
        .expect("collections");
    let metrics = collections
        .get_storage_status(api::GetStorageStatusRequest {})
        .await
        .expect("metrics")
        .into_inner();
    assert_eq!(metrics.batch_queries_in_flight, 0);
    server.shutdown().await.expect("shutdown");
}
