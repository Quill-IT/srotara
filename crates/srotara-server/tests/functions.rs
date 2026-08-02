use sha2::{Digest, Sha256};
use srotara_api::v1 as api;
use srotara_api::v1::document_service_client::DocumentServiceClient;
use srotara_api::v1::function_service_client::FunctionServiceClient;
use srotara_api::v1::query_service_client::QueryServiceClient;
use srotara_catalog as catalog;
use srotara_testkit::{TestServer, TestServerOptions};
use tempfile::tempdir;

fn collection() -> catalog::CollectionDefinition {
    use catalog::{Cardinality, FieldDefinition, IndexDefinition, IndexType, ValueType};
    catalog::CollectionDefinition {
        name: "People".to_owned(),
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
                name: "age".to_owned(),
                value_type: ValueType::Int64,
                cardinality: Cardinality::Scalar,
                key: false,
                index: None,
                nullable: Some(false),
                precision: None,
                scale: None,
            },
            FieldDefinition {
                name: "secret".to_owned(),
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

fn adult_module() -> Vec<u8> {
    // Load the first declared field and first typed argument through their entry offsets. The
    // undeclared `secret` field is never present.
    wat::parse_str(
        r#"(module
            (memory (export "memory") 1 1)
            (func (export "srotara_predicate_v1") (param $frame i32) (param i32) (result i32)
                local.get $frame
                local.get $frame
                i32.const 40
                i32.add
                i32.load
                i32.add
                i64.load
                local.get $frame
                local.get $frame
                i32.const 56
                i32.add
                i32.load
                i32.add
                i64.load
                i64.ge_s))"#,
    )
    .expect("valid WAT fixture")
}

fn descriptor(module: &[u8]) -> api::FunctionDescriptor {
    api::FunctionDescriptor {
        collection: "People".to_owned(),
        collection_id: Vec::new(),
        name: "is-adult".to_owned(),
        semantic_version: "1.0.0".to_owned(),
        abi_version: 1,
        sha256_digest: Sha256::digest(module).to_vec(),
        signature: b"test-approval".to_vec(),
        signer: "integration-key".to_owned(),
        fields: vec![api::FunctionField {
            name: "age".to_owned(),
            value_type: api::ValueType::Int64.into(),
            cardinality: api::Cardinality::Scalar.into(),
            nullable: false,
            decimal_scale: None,
        }],
        arguments: vec![api::FunctionField {
            name: "minimum_age".to_owned(),
            value_type: api::ValueType::Int64.into(),
            cardinality: api::Cardinality::Scalar.into(),
            nullable: false,
            decimal_scale: None,
        }],
        resource_policy: Some(api::FunctionResourcePolicy {
            fuel: 100_000,
            wall_time_micros: 20_000,
            memory_bytes: 2 * 1024 * 1024,
            input_bytes: 256 * 1024,
            output_bytes: 4,
            wasm_stack_bytes: 512 * 1024,
            candidate_count: 1_000,
        }),
        registration_sequence: 0,
    }
}

#[tokio::test]
async fn function_lifecycle_query_reduction_and_restart() {
    let data = tempdir().expect("data");
    let options = TestServerOptions {
        data_dir: Some(data.path().to_path_buf()),
        collections: vec![collection()],
        recovery_log_bytes: 64 * 1024,
        primary_delta_bytes: 64 * 1024,
        ..TestServerOptions::default()
    };
    let server = TestServer::start(options.clone()).await.expect("start");
    let module = adult_module();
    let mut functions = FunctionServiceClient::connect(server.endpoint())
        .await
        .expect("functions");
    let registered = functions
        .register_function(api::RegisterFunctionRequest {
            function: Some(descriptor(&module)),
            wasm_module: module.clone(),
        })
        .await
        .expect("register")
        .into_inner()
        .function
        .expect("descriptor");
    assert!(registered.registration_sequence > 0);
    let duplicate = functions
        .register_function(api::RegisterFunctionRequest {
            function: Some(descriptor(&module)),
            wasm_module: module,
        })
        .await
        .expect_err("immutable duplicate");
    assert_eq!(duplicate.code(), tonic::Code::AlreadyExists);

    let mut documents = DocumentServiceClient::connect(server.endpoint())
        .await
        .expect("documents");
    for (id, age) in [("minor", 17), ("adult", 21)] {
        documents
            .put_document(api::PutDocumentRequest {
                collection: "People".to_owned(),
                document: Some(api::DocumentInput {
                    representation: Some(api::document_input::Representation::Json(
                        serde_json::to_vec(&serde_json::json!({
                            "id": id,
                            "category": "person",
                            "age": age,
                            "secret": "never-visible-to-wasm"
                        }))
                        .expect("json"),
                    )),
                }),
                expiration: None,
            })
            .await
            .expect("put");
    }
    let response = query(&server).await;
    assert_eq!(response.documents.len(), 1);
    let document: serde_json::Value =
        serde_json::from_slice(&response.documents[0]).expect("result");
    assert_eq!(document["id"], "adult");
    let explain = response.explain.expect("explain");
    assert_eq!(explain.candidate_documents, 2);
    assert_eq!(explain.custom_predicate_candidates, 2);
    assert_eq!(explain.custom_predicate_matches, 1);
    assert!(explain.plan.contains("wasm-predicate"));

    server.shutdown().await.expect("shutdown");
    let restarted = TestServer::start(options).await.expect("restart");
    assert_eq!(query(&restarted).await.documents.len(), 1);
    let mut functions = FunctionServiceClient::connect(restarted.endpoint())
        .await
        .expect("functions after restart");
    assert_eq!(
        functions
            .list_functions(api::ListFunctionsRequest { limit: 10 })
            .await
            .expect("list")
            .into_inner()
            .functions
            .len(),
        1
    );
    functions
        .delete_function(api::DeleteFunctionRequest {
            name: "is-adult".to_owned(),
            semantic_version: "1.0.0".to_owned(),
        })
        .await
        .expect("delete");
    assert_eq!(
        functions
            .get_function(api::GetFunctionRequest {
                name: "is-adult".to_owned(),
                semantic_version: "1.0.0".to_owned(),
            })
            .await
            .expect_err("deleted")
            .code(),
        tonic::Code::NotFound
    );
    restarted.shutdown().await.expect("shutdown restarted");
}

#[allow(deprecated)]
async fn query(server: &TestServer) -> api::QueryResponse {
    let mut queries = QueryServiceClient::connect(server.endpoint())
        .await
        .expect("queries");
    queries
        .execute_query(api::ExecuteQueryRequest {
            collection: "People".to_owned(),
            query: Vec::new(),
            expression: Some(api::QueryExpression {
                node: Some(api::query_expression::Node::Equals(
                    api::EqualityPredicate {
                        field: "category".to_owned(),
                        value: Some(api::FieldValue {
                            kind: Some(api::field_value::Kind::StringValue("person".to_owned())),
                        }),
                    },
                )),
            }),
            fields: vec!["age".to_owned()],
            limit: 10,
            explain: true,
            cursor: String::new(),
            custom_predicate: Some(api::CustomPredicateInvocation {
                name: "is-adult".to_owned(),
                version: "1.0.0".to_owned(),
                arguments: vec![api::FunctionArgument {
                    name: "minimum_age".to_owned(),
                    value: Some(api::FieldValue {
                        kind: Some(api::field_value::Kind::Int64Value(18)),
                    }),
                }],
            }),
            consistency: 0,
            partial_result_policy: 0,
            topology_epoch: 0,
            response_format: api::DocumentResponseFormat::Json.into(),
        })
        .await
        .expect("custom query")
        .into_inner()
}
