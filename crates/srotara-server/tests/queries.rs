use std::collections::BTreeSet;
use std::fs::OpenOptions;
use std::io::{Read, Seek, SeekFrom, Write};

use serde_json::Value;
use srotara_api::v1 as api;
use srotara_api::v1::collection_service_client::CollectionServiceClient;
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
        expiration: catalog::ExpirationPolicy {
            default_ttl_seconds: None,
            max_ttl_seconds: Some(3_600),
            document_override: catalog::DocumentOverride::Any,
        },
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
            indexed("scores", T::Int64, C::Array, IndexType::Numeric, false),
            indexed("ratio", T::Float64, C::Scalar, IndexType::Numeric, false),
            F {
                name: "amount".to_owned(),
                value_type: T::Decimal,
                cardinality: C::Scalar,
                key: false,
                index: Some(IndexDefinition {
                    index_type: IndexType::Numeric,
                }),
                nullable: Some(false),
                precision: Some(18),
                scale: Some(2),
            },
            indexed("event_date", T::Date, C::Scalar, IndexType::Date, false),
            indexed(
                "created",
                T::Timestamp,
                C::Scalar,
                IndexType::Timestamp,
                false,
            ),
            indexed("tags", T::String, C::Array, IndexType::String, false),
            indexed("optional", T::String, C::Scalar, IndexType::String, true),
            F {
                name: "payload".to_owned(),
                value_type: T::String,
                cardinality: C::Scalar,
                key: false,
                index: None,
                nullable: Some(false),
                precision: None,
                scale: None,
            },
        ],
    }
}

fn dense_candidate_definition() -> catalog::CollectionDefinition {
    catalog::CollectionDefinition {
        name: "DenseCandidates".to_owned(),
        schema_version: 1,
        expiration: catalog::ExpirationPolicy::default(),
        fields: vec![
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
                name: "cohort".to_owned(),
                value_type: catalog::ValueType::String,
                cardinality: catalog::Cardinality::Scalar,
                key: false,
                index: Some(catalog::IndexDefinition {
                    index_type: catalog::IndexType::String,
                }),
                nullable: Some(false),
                precision: None,
                scale: None,
            },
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

fn range(
    field: &str,
    lower: Option<(api::field_value::Kind, bool)>,
    upper: Option<(api::field_value::Kind, bool)>,
) -> api::QueryExpression {
    let bound = |(kind, inclusive)| api::QueryBound {
        value: Some(api::FieldValue { kind: Some(kind) }),
        inclusive,
    };
    api::QueryExpression {
        node: Some(api::query_expression::Node::Range(api::RangePredicate {
            field: field.to_owned(),
            lower: lower.map(bound),
            upper: upper.map(bound),
        })),
    }
}

fn residual(
    field: &str,
    operator: api::ComparisonOperator,
    kind: api::field_value::Kind,
) -> api::QueryExpression {
    api::QueryExpression {
        node: Some(api::query_expression::Node::Residual(
            api::ResidualPredicate {
                field: field.to_owned(),
                operator: operator as i32,
                value: Some(api::FieldValue { kind: Some(kind) }),
            },
        )),
    }
}

fn document(index: usize, category: &str, tags: &[&str], optional: Option<&str>) -> Vec<u8> {
    serde_json::to_vec(&serde_json::json!({
        "id": format!("record-{index:04}"),
        "category": category,
        "score": i64::try_from(index % 10).expect("small score"),
        "scores": [i64::try_from(index % 10).expect("small score"), 100],
        "ratio": (index as f64) - 150.0,
        "amount": format!("{}.{:02}", index / 100, index % 100),
        "event_date": format!("2025-01-{:02}", (index % 28) + 1),
        "created": format!("2025-01-01T00:{:02}:00Z", index % 60),
        "tags": tags,
        "optional": optional,
        "payload": if index % 4 == 0 { "accepted" } else { "rejected" },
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
}

#[allow(deprecated)]
async fn execute_limit(
    client: &mut QueryServiceClient<tonic::transport::Channel>,
    expression: api::QueryExpression,
    limit: u32,
) -> api::QueryResponse {
    client
        .execute_query(api::ExecuteQueryRequest {
            collection: "Searchable".to_owned(),
            query: Vec::new(),
            expression: Some(expression),
            fields: vec!["category".to_owned()],
            limit,
            explain: true,
            cursor: String::new(),
            custom_predicate: None,
            consistency: 0,
            partial_result_policy: 0,
            topology_epoch: 0,
            response_format: api::DocumentResponseFormat::Json.into(),
        })
        .await
        .expect("limited query")
        .into_inner()
}

#[allow(deprecated)]
async fn execute_named_limit(
    client: &mut QueryServiceClient<tonic::transport::Channel>,
    collection: &str,
    expression: api::QueryExpression,
    limit: u32,
) -> api::QueryResponse {
    client
        .execute_query(api::ExecuteQueryRequest {
            collection: collection.to_owned(),
            query: Vec::new(),
            expression: Some(expression),
            fields: vec!["id".to_owned()],
            limit,
            explain: true,
            cursor: String::new(),
            custom_predicate: None,
            consistency: 0,
            partial_result_policy: 0,
            topology_epoch: 0,
            response_format: api::DocumentResponseFormat::Json.into(),
        })
        .await
        .expect("named limited query")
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
#[allow(deprecated)]
async fn real_server_equality_arrays_null_boolean_stale_postings_and_restart() {
    let data = tempdir().expect("persistent data");
    let options = TestServerOptions {
        data_dir: Some(data.path().to_path_buf()),
        collections: vec![definition()],
        recovery_log_bytes: 64 * 1024,
        primary_delta_bytes: 64 * 1024,
        performance_sample_rate: 1,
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

    let server = TestServer::start(options.clone()).await.expect("restart");
    let mut reads = DocumentServiceClient::connect(server.endpoint())
        .await
        .expect("reads");
    reads
        .get_document(api::GetDocumentRequest {
            collection: "Searchable".to_owned(),
            key: Some(api::PrimaryKey {
                value: Some(api::primary_key::Value::StringValue(
                    "record-0001".to_owned(),
                )),
            }),
            fields: vec!["category".to_owned()],
            include_metadata: false,
            response_format: api::DocumentResponseFormat::Json.into(),
        })
        .await
        .expect("profiled key read");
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
    let boolean = and(vec![even.clone(), shared.clone()]);
    let result = execute(&mut queries, boolean.clone()).await;
    assert_eq!(result.documents.len(), 148);
    let explain = result.explain.expect("explain");
    assert!(explain.immutable_posting_lookups >= 2);
    assert_eq!(explain.returned_documents, 148);
    assert!(explain.primary_generation_probes >= explain.validated_documents);
    assert!(explain.candidate_generation_ns > 0);
    assert!(explain.record_loading_ns > 0);

    let limited = queries
        .execute_query(api::ExecuteQueryRequest {
            collection: "Searchable".to_owned(),
            query: Vec::new(),
            expression: Some(boolean),
            fields: vec!["category".to_owned()],
            limit: 1,
            explain: true,
            cursor: String::new(),
            custom_predicate: None,
            consistency: 0,
            partial_result_policy: 0,
            topology_epoch: 0,
            response_format: api::DocumentResponseFormat::Json.into(),
        })
        .await
        .expect("limit-aware Boolean query")
        .into_inner();
    assert_eq!(limited.documents.len(), 1);
    let limited_explain = limited.explain.expect("limited explain");
    assert!(
        limited_explain.immutable_posting_lookups < explain.immutable_posting_lookups,
        "small limits should defer non-driving conjunct postings"
    );

    let dense_equality = execute_limit(&mut queries, shared.clone(), 1).await;
    assert_eq!(dense_equality.documents.len(), 1);
    let dense_equality_explain = dense_equality.explain.expect("dense equality explain");
    assert_eq!(
        dense_equality_explain.candidate_documents, 2,
        "the stale posting for replaced document 1 is consumed before the first live match"
    );
    assert!(dense_equality_explain.plan.contains("lazy-posting-cursors"));

    let dense_union = execute_limit(
        &mut queries,
        or(vec![
            equals(
                "category",
                api::field_value::Kind::StringValue("even".to_owned()),
            ),
            equals(
                "category",
                api::field_value::Kind::StringValue("odd".to_owned()),
            ),
        ]),
        1,
    )
    .await;
    assert_eq!(dense_union.documents.len(), 1);
    assert_eq!(
        dense_union
            .explain
            .expect("dense union explain")
            .candidate_documents,
        1
    );

    let anchored_not = execute_limit(
        &mut queries,
        and(vec![
            shared.clone(),
            not(equals(
                "tags",
                api::field_value::Kind::StringValue("fifth".to_owned()),
            )),
        ]),
        1,
    )
    .await;
    assert_eq!(anchored_not.documents.len(), 1);
    let anchored_not_explain = anchored_not.explain.expect("anchored NOT explain");
    assert_eq!(anchored_not_explain.candidate_documents, 1);
    assert_eq!(anchored_not_explain.mutable_records_scanned, 0);

    let standalone_not = execute_limit(
        &mut queries,
        not(equals(
            "category",
            api::field_value::Kind::StringValue("even".to_owned()),
        )),
        1,
    )
    .await;
    assert_eq!(standalone_not.documents.len(), 1);
    let standalone_not_explain = standalone_not.explain.expect("standalone NOT explain");
    assert_eq!(standalone_not_explain.candidate_documents, 1);
    assert_eq!(
        standalone_not_explain.mutable_records_scanned, 0,
        "standalone NOT must seek the ordered mmap universe rather than enumerate hash slots"
    );

    let typed = queries
        .execute_query(api::ExecuteQueryRequest {
            collection: "Searchable".to_owned(),
            query: Vec::new(),
            expression: Some(even.clone()),
            fields: vec!["category".to_owned()],
            limit: 1_000,
            explain: false,
            cursor: String::new(),
            custom_predicate: None,
            consistency: 0,
            partial_result_policy: 0,
            topology_epoch: 0,
            response_format: api::DocumentResponseFormat::Typed.into(),
        })
        .await
        .expect("typed query")
        .into_inner();
    assert!(typed.documents.is_empty());
    assert_eq!(typed.typed_documents.len(), 148);
    assert!(typed.typed_documents.iter().all(|document| {
        document
            .fields
            .iter()
            .map(|field| field.name.as_str())
            .collect::<BTreeSet<_>>()
            == BTreeSet::from(["category", "id"])
    }));
    assert!(explain.serialization_ns > 0);
    assert!(explain.state_lock_hold_ns > 0);
    assert!(explain.field_decode_ns > 0);
    assert!(explain.record_bytes_read > 0);
    assert!(explain.bytes_checksummed > 0);
    assert!(explain.fields_decoded > 0);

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
    let mut collections = CollectionServiceClient::connect(server.endpoint())
        .await
        .expect("collections");
    let performance = collections
        .get_storage_status(api::GetStorageStatusRequest {})
        .await
        .expect("storage status")
        .into_inner()
        .engine_performance
        .expect("engine performance");
    assert_eq!(performance.sample_rate, 1);
    assert!(performance.sampled_key_reads >= 1);
    assert!(performance.sampled_queries >= 3);
    assert!(performance.primary_generation_probes > 0);
    assert!(performance.serialization_ns > 0);
    assert!(performance.state_lock_hold_ns > 0);
    assert!(performance.field_decode_ns > 0);
    assert!(performance.record_bytes_read > 0);
    assert!(performance.bytes_checksummed > 0);
    assert!(performance.fields_decoded > 0);
    assert!(performance.sampled_dispatches > 0);
    assert!(performance.dispatch_execution_ns > 0);
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
#[allow(deprecated)]
async fn real_server_ranges_residual_pagination_cursor_integrity_and_ttl_cleanup() {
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
        documents
            .put_document(api::PutDocumentRequest {
                collection: "Searchable".to_owned(),
                document: Some(api::DocumentInput {
                    representation: Some(api::document_input::Representation::Json(document(
                        index,
                        "range",
                        &["range"],
                        None,
                    ))),
                }),
                expiration: None,
            })
            .await
            .expect("put");
    }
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

    let server = TestServer::start(options.clone()).await.expect("restart");
    let mut queries = QueryServiceClient::connect(server.endpoint())
        .await
        .expect("queries");
    let score_range = range(
        "score",
        Some((api::field_value::Kind::Int64Value(3), true)),
        Some((api::field_value::Kind::Int64Value(7), true)),
    );
    assert_eq!(
        execute(&mut queries, score_range.clone())
            .await
            .documents
            .len(),
        150
    );
    let array_any = range(
        "scores",
        Some((api::field_value::Kind::Int64Value(100), true)),
        Some((api::field_value::Kind::Int64Value(100), true)),
    );
    assert_eq!(execute(&mut queries, array_any).await.documents.len(), 299);
    let float_boundary = range(
        "ratio",
        Some((api::field_value::Kind::Float64Value(-1.0), true)),
        Some((api::field_value::Kind::Float64Value(1.0), true)),
    );
    assert_eq!(
        execute(&mut queries, float_boundary).await.documents.len(),
        3
    );
    let lower_only = range(
        "ratio",
        Some((api::field_value::Kind::Float64Value(149.0), true)),
        None,
    );
    assert_eq!(execute(&mut queries, lower_only).await.documents.len(), 1);
    let nan = queries
        .execute_query(api::ExecuteQueryRequest {
            collection: "Searchable".to_owned(),
            query: Vec::new(),
            expression: Some(range(
                "ratio",
                Some((api::field_value::Kind::Float64Value(f64::NAN), true)),
                None,
            )),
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
        .expect_err("indexed NaN");
    assert_eq!(nan.code(), tonic::Code::InvalidArgument);
    let decimal_boundary = range(
        "amount",
        Some((
            api::field_value::Kind::DecimalValue("1.00".to_owned()),
            true,
        )),
        Some((
            api::field_value::Kind::DecimalValue("1.09".to_owned()),
            true,
        )),
    );
    assert_eq!(
        execute(&mut queries, decimal_boundary)
            .await
            .documents
            .len(),
        10
    );
    let date_boundary = range(
        "event_date",
        Some((
            api::field_value::Kind::DateValue("2025-01-10".to_owned()),
            true,
        )),
        Some((
            api::field_value::Kind::DateValue("2025-01-10".to_owned()),
            true,
        )),
    );
    assert_eq!(
        execute(&mut queries, date_boundary).await.documents.len(),
        11
    );
    let timestamp_exclusive = range(
        "created",
        Some((
            api::field_value::Kind::TimestampValue("2025-01-01T00:10:00Z".to_owned()),
            false,
        )),
        Some((
            api::field_value::Kind::TimestampValue("2025-01-01T00:12:00Z".to_owned()),
            false,
        )),
    );
    assert_eq!(
        execute(&mut queries, timestamp_exclusive)
            .await
            .documents
            .len(),
        5
    );
    let filtered = and(vec![
        score_range,
        residual(
            "payload",
            api::ComparisonOperator::Eq,
            api::field_value::Kind::StringValue("accepted".to_owned()),
        ),
    ]);
    assert_eq!(execute(&mut queries, filtered).await.documents.len(), 30);
    let unanchored = queries
        .execute_query(api::ExecuteQueryRequest {
            collection: "Searchable".to_owned(),
            query: Vec::new(),
            expression: Some(residual(
                "payload",
                api::ComparisonOperator::Eq,
                api::field_value::Kind::StringValue("accepted".to_owned()),
            )),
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
        .expect_err("unanchored residual");
    assert_eq!(unanchored.code(), tonic::Code::InvalidArgument);

    let every_score = range(
        "score",
        Some((api::field_value::Kind::Int64Value(0), true)),
        Some((api::field_value::Kind::Int64Value(9), true)),
    );
    let mut cursor = String::new();
    let mut paged_ids = BTreeSet::new();
    loop {
        let response = queries
            .execute_query(api::ExecuteQueryRequest {
                collection: "Searchable".to_owned(),
                query: Vec::new(),
                expression: Some(every_score.clone()),
                fields: Vec::new(),
                limit: 17,
                explain: false,
                cursor: cursor.clone(),
                custom_predicate: None,
                consistency: 0,
                partial_result_policy: 0,
                topology_epoch: 0,
                response_format: api::DocumentResponseFormat::Json.into(),
            })
            .await
            .expect("page")
            .into_inner();
        paged_ids.extend(ids(&response));
        cursor = response.next_cursor;
        if cursor.is_empty() {
            break;
        }
    }
    assert_eq!(paged_ids.len(), 299);

    let first = queries
        .execute_query(api::ExecuteQueryRequest {
            collection: "Searchable".to_owned(),
            query: Vec::new(),
            expression: Some(every_score.clone()),
            fields: Vec::new(),
            limit: 2,
            explain: false,
            cursor: String::new(),
            custom_predicate: None,
            consistency: 0,
            partial_result_policy: 0,
            topology_epoch: 0,
            response_format: api::DocumentResponseFormat::Json.into(),
        })
        .await
        .expect("first page")
        .into_inner();
    let mut tampered = first.next_cursor.clone().into_bytes();
    tampered[10] ^= 1;
    let tampered = String::from_utf8(tampered).expect("ASCII cursor");
    let error = queries
        .execute_query(api::ExecuteQueryRequest {
            collection: "Searchable".to_owned(),
            query: Vec::new(),
            expression: Some(every_score),
            fields: Vec::new(),
            limit: 2,
            explain: false,
            cursor: tampered,
            custom_predicate: None,
            consistency: 0,
            partial_result_policy: 0,
            topology_epoch: 0,
            response_format: api::DocumentResponseFormat::Json.into(),
        })
        .await
        .expect_err("tampered cursor");
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    let cross_query = queries
        .execute_query(api::ExecuteQueryRequest {
            collection: "Searchable".to_owned(),
            query: Vec::new(),
            expression: Some(range(
                "score",
                Some((api::field_value::Kind::Int64Value(0), true)),
                Some((api::field_value::Kind::Int64Value(8), true)),
            )),
            fields: Vec::new(),
            limit: 2,
            explain: false,
            cursor: first.next_cursor,
            custom_predicate: None,
            consistency: 0,
            partial_result_policy: 0,
            topology_epoch: 0,
            response_format: api::DocumentResponseFormat::Json.into(),
        })
        .await
        .expect_err("cross-query cursor");
    assert_eq!(cross_query.code(), tonic::Code::InvalidArgument);

    documents = DocumentServiceClient::connect(server.endpoint())
        .await
        .expect("documents");
    documents
        .put_document(api::PutDocumentRequest {
            collection: "Searchable".to_owned(),
            document: Some(api::DocumentInput {
                representation: Some(api::document_input::Representation::Json(document(
                    9_999,
                    "ttl",
                    &["ttl"],
                    None,
                ))),
            }),
            expiration: Some(api::DocumentExpiration {
                expiration: Some(api::document_expiration::Expiration::TtlSeconds(1)),
            }),
        })
        .await
        .expect("TTL put");
    server.shutdown().await.expect("TTL restart shutdown");
    let server = TestServer::start(options).await.expect("TTL restart");
    documents = DocumentServiceClient::connect(server.endpoint())
        .await
        .expect("documents after TTL restart");
    tokio::time::sleep(std::time::Duration::from_millis(2_300)).await;
    let expired = documents
        .get_document(api::GetDocumentRequest {
            collection: "Searchable".to_owned(),
            key: Some(api::PrimaryKey {
                value: Some(api::primary_key::Value::StringValue(
                    "record-9999".to_owned(),
                )),
            }),
            fields: Vec::new(),
            include_metadata: true,
            response_format: api::DocumentResponseFormat::Json.into(),
        })
        .await
        .expect_err("expired document is logically absent");
    assert_eq!(expired.code(), tonic::Code::NotFound);
    let mut collections = CollectionServiceClient::connect(server.endpoint())
        .await
        .expect("collections");
    let status = collections
        .get_collection_status(api::GetCollectionStatusRequest {
            name: "Searchable".to_owned(),
        })
        .await
        .expect("status")
        .into_inner();
    assert!(status.expired_documents_cleaned >= 1);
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
        primary_delta_bytes: 256 * 1024,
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
            cursor: String::new(),
            custom_predicate: None,
            consistency: 0,
            partial_result_policy: 0,
            topology_epoch: 0,
            response_format: api::DocumentResponseFormat::Json.into(),
        })
        .await
        .expect_err("quarantined collection");
    assert_eq!(error.code(), tonic::Code::DataLoss);
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
#[allow(deprecated)]
async fn corrupt_sealed_range_quarantines_only_affected_collection() {
    let data = tempdir().expect("persistent data");
    let options = TestServerOptions {
        data_dir: Some(data.path().to_path_buf()),
        collections: vec![definition()],
        recovery_log_bytes: 64 * 1024,
        primary_delta_bytes: 256 * 1024,
        ..TestServerOptions::default()
    };
    let server = TestServer::start(options.clone()).await.expect("start");
    let mut documents = DocumentServiceClient::connect(server.endpoint())
        .await
        .expect("documents");
    for index in 0..250 {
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
    let range_file = std::fs::read_dir(collection)
        .expect("document files")
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| name.starts_with("range-g"))
        })
        .expect("sealed range");
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(range_file)
        .expect("range");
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
            expression: Some(range(
                "score",
                Some((api::field_value::Kind::Int64Value(1), true)),
                Some((api::field_value::Kind::Int64Value(3), true)),
            )),
            fields: Vec::new(),
            limit: 100,
            explain: false,
            cursor: String::new(),
            custom_predicate: None,
            consistency: 0,
            partial_result_policy: 0,
            topology_epoch: 0,
            response_format: api::DocumentResponseFormat::Json.into(),
        })
        .await
        .expect_err("quarantined range collection");
    assert_eq!(error.code(), tonic::Code::DataLoss);
    server.shutdown().await.expect("shutdown");
}

#[tokio::test]
#[allow(deprecated)]
async fn real_server_dense_active_posting_is_lazy_and_rebuilds_after_restart() {
    let data = tempdir().expect("persistent data");
    let options = TestServerOptions {
        data_dir: Some(data.path().to_path_buf()),
        collections: vec![dense_candidate_definition()],
        recovery_log_bytes: 32 * 1024 * 1024,
        primary_delta_bytes: 32 * 1024 * 1024,
        flush_interval_ms: 60_000,
        performance_sample_rate: 1,
        ..TestServerOptions::default()
    };
    let server = TestServer::start(options.clone()).await.expect("start");
    let mut documents = DocumentServiceClient::connect(server.endpoint())
        .await
        .expect("documents");
    for index in 0..4_200 {
        let json = serde_json::to_vec(&serde_json::json!({
            "id": format!("dense-{index:05}"),
            "cohort": "all",
        }))
        .expect("dense JSON");
        documents
            .put_document(api::PutDocumentRequest {
                collection: "DenseCandidates".to_owned(),
                document: Some(api::DocumentInput {
                    representation: Some(api::document_input::Representation::Json(json)),
                }),
                expiration: None,
            })
            .await
            .expect("put dense document");
    }
    let replacement = serde_json::to_vec(&serde_json::json!({
        "id": "dense-00000",
        "cohort": "other",
    }))
    .expect("replacement JSON");
    documents
        .put_document(api::PutDocumentRequest {
            collection: "DenseCandidates".to_owned(),
            document: Some(api::DocumentInput {
                representation: Some(api::document_input::Representation::Json(replacement)),
            }),
            expiration: None,
        })
        .await
        .expect("replace first dense document");
    let mut queries = QueryServiceClient::connect(server.endpoint())
        .await
        .expect("queries");
    let expression = equals(
        "cohort",
        api::field_value::Kind::StringValue("all".to_owned()),
    );
    let result = execute_named_limit(&mut queries, "DenseCandidates", expression.clone(), 1).await;
    assert_eq!(ids(&result), BTreeSet::from(["dense-00001".to_owned()]));
    let explain = result.explain.expect("dense active explain");
    assert_eq!(explain.candidate_documents, 2);
    assert_eq!(explain.validated_documents, 2);
    assert!(explain.plan.contains("lazy-posting-cursors"));
    server.shutdown().await.expect("shutdown");

    let server = TestServer::start(options).await.expect("restart");
    let mut queries = QueryServiceClient::connect(server.endpoint())
        .await
        .expect("restarted queries");
    let recovered = execute_named_limit(&mut queries, "DenseCandidates", expression, 1).await;
    assert_eq!(ids(&recovered), BTreeSet::from(["dense-00001".to_owned()]));
    let recovered_explain = recovered.explain.expect("recovered dense explain");
    assert_eq!(recovered_explain.candidate_documents, 2);
    assert_eq!(recovered_explain.validated_documents, 2);
    server.shutdown().await.expect("shutdown restarted server");
}
