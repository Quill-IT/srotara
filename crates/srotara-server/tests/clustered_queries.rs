use std::net::TcpListener;

use srotara_api::v1 as api;
use srotara_api::v1::document_service_client::DocumentServiceClient;
use srotara_api::v1::query_service_client::QueryServiceClient;
use srotara_api::v1::topology_service_client::TopologyServiceClient;
use srotara_catalog as catalog;
use srotara_client::{ClientConfig, SmartClient};
use srotara_cluster::{HASH_ALGORITHM, Key, Node, PartitionOwner, Topology};
use srotara_testkit::{TestClusterConfig, TestServer, TestServerOptions};
use uuid::Uuid;

fn collection() -> catalog::CollectionDefinition {
    catalog::CollectionDefinition {
        name: "Clustered".to_owned(),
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
                name: "group".to_owned(),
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

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind temporary port")
        .local_addr()
        .expect("temporary address")
        .port()
}

fn equality(field: &str, value: &str) -> api::QueryExpression {
    api::QueryExpression {
        node: Some(api::query_expression::Node::Equals(
            api::EqualityPredicate {
                field: field.to_owned(),
                value: Some(api::FieldValue {
                    kind: Some(api::field_value::Kind::StringValue(value.to_owned())),
                }),
            },
        )),
    }
}

#[allow(deprecated)]
fn query(expression: api::QueryExpression, limit: u32, cursor: String) -> api::ExecuteQueryRequest {
    api::ExecuteQueryRequest {
        collection: "Clustered".to_owned(),
        query: Vec::new(),
        expression: Some(expression),
        fields: vec!["id".to_owned()],
        limit,
        explain: true,
        cursor,
        custom_predicate: None,
        consistency: api::ConsistencyLevel::Primary as i32,
        partial_result_policy: api::PartialResultPolicy::RequireComplete as i32,
        topology_epoch: 1,
        response_format: api::DocumentResponseFormat::Json.into(),
    }
}

#[tokio::test]
async fn three_process_topology_scatter_reduce_pruning_cursor_and_partial_failure() {
    let ports = [free_port(), free_port(), free_port()];
    let nodes: Vec<_> = ports
        .iter()
        .enumerate()
        .map(|(index, port)| Node {
            id: format!("cluster-node-{index}"),
            client_endpoint: format!("http://127.0.0.1:{port}"),
            internode_endpoint: format!("http://127.0.0.1:{port}"),
        })
        .collect();
    let topology = Topology {
        cluster_id: Uuid::new_v4(),
        epoch: 1,
        hash_algorithm: HASH_ALGORITHM.to_owned(),
        partition_count: 3,
        nodes: nodes.clone(),
        owners: (0..3)
            .map(|partition_id| PartitionOwner {
                partition_id,
                node_id: format!("cluster-node-{partition_id}"),
            })
            .collect(),
    };
    let cluster = TestClusterConfig {
        topology: topology.clone(),
        cursor_signing_key_sha256: "42".repeat(32),
        query_parallelism: 2,
        query_retries: 1,
        partition_timeout_ms: 2_000,
    };
    let mut servers = Vec::new();
    for (index, port) in ports.into_iter().enumerate() {
        servers.push(
            TestServer::start(TestServerOptions {
                listen: format!("127.0.0.1:{port}"),
                node_id: format!("cluster-node-{index}"),
                collections: vec![collection()],
                cluster: Some(cluster.clone()),
                ..TestServerOptions::default()
            })
            .await
            .expect("start clustered node"),
        );
    }

    let mut topology_client = TopologyServiceClient::connect(servers[0].endpoint())
        .await
        .expect("topology client");
    let discovered = topology_client
        .get_topology(api::GetTopologyRequest {
            expected_cluster_id: topology.cluster_id.to_string(),
        })
        .await
        .expect("topology")
        .into_inner();
    assert_eq!(discovered.epoch, 1);
    assert_eq!(discovered.owners.len(), 3);
    let smart = SmartClient::discover(ClientConfig {
        seeds: vec![servers[0].endpoint()],
        expected_cluster_id: Some(topology.cluster_id),
        timeout: std::time::Duration::from_secs(2),
    })
    .await
    .expect("smart-client discovery");
    assert_eq!(smart.topology().await.epoch, 1);

    for index in 0..30 {
        let id = format!("item-{index:03}");
        let partition = topology
            .partition_for_key(Key::String(&id))
            .expect("route key");
        let mut documents = DocumentServiceClient::connect(servers[partition as usize].endpoint())
            .await
            .expect("document client");
        documents
            .put_document(api::PutDocumentRequest {
                collection: "Clustered".to_owned(),
                document: Some(api::DocumentInput {
                    representation: Some(api::document_input::Representation::Json(
                        serde_json::to_vec(&serde_json::json!({"id": id, "group": "all"}))
                            .expect("document JSON"),
                    )),
                }),
                expiration: None,
            })
            .await
            .expect("put routed document");
    }

    let redirect_key = (0_u64..)
        .map(|candidate| format!("redirect-{candidate}"))
        .find(|candidate| topology.partition_for_key(Key::String(candidate)).ok() == Some(1))
        .expect("key owned by second node");
    assert_eq!(
        smart
            .route(Key::String(&redirect_key))
            .await
            .expect("smart route")
            .id,
        "cluster-node-1"
    );
    let mut wrong_owner = DocumentServiceClient::connect(servers[0].endpoint())
        .await
        .expect("wrong-owner client");
    let redirect = wrong_owner
        .get_document(api::GetDocumentRequest {
            collection: "Clustered".to_owned(),
            key: Some(api::PrimaryKey {
                value: Some(api::primary_key::Value::StringValue(redirect_key)),
            }),
            fields: Vec::new(),
            include_metadata: false,
            response_format: api::DocumentResponseFormat::Json.into(),
        })
        .await
        .expect_err("wrong owner redirects");
    assert_eq!(redirect.code(), tonic::Code::FailedPrecondition);
    assert_eq!(
        redirect
            .metadata()
            .get("x-srotara-partition-id")
            .and_then(|value| value.to_str().ok()),
        Some("1"),
    );

    let mut queries = QueryServiceClient::connect(servers[0].endpoint())
        .await
        .expect("query client");
    let first = queries
        .execute_query(query(equality("group", "all"), 7, String::new()))
        .await
        .expect("distributed first page")
        .into_inner();
    assert_eq!(first.documents.len(), 7);
    let first_metadata = first.distributed.as_ref().expect("distributed metadata");
    assert!(first_metadata.complete);
    assert_eq!(first_metadata.queried_partitions, vec![0, 1, 2]);
    assert!(!first.next_cursor.is_empty());

    let mut count = first.documents.len();
    let mut cursor = first.next_cursor;
    while !cursor.is_empty() {
        let page = queries
            .execute_query(query(equality("group", "all"), 7, cursor))
            .await
            .expect("distributed continuation")
            .into_inner();
        count += page.documents.len();
        cursor = page.next_cursor;
    }
    assert_eq!(count, 30);

    let key = "item-017";
    let pruned = queries
        .execute_query(query(
            api::QueryExpression {
                node: Some(api::query_expression::Node::And(api::QueryAnd {
                    children: vec![equality("id", key), equality("group", "all")],
                })),
            },
            10,
            String::new(),
        ))
        .await
        .expect("partition-pruned query")
        .into_inner();
    assert_eq!(pruned.documents.len(), 1);
    assert_eq!(
        pruned
            .distributed
            .expect("pruned metadata")
            .queried_partitions,
        vec![
            topology
                .partition_for_key(Key::String(key))
                .expect("route key")
        ],
    );

    let mut batch = queries
        .execute_query_batch(api::ExecuteQueryBatchRequest {
            batch_id: "cluster-batch".to_owned(),
            queries: vec![api::QueryBatchItem {
                query_id: "cluster-query".to_owned(),
                query: Some(query(equality("group", "all"), 100, String::new())),
                timeout_ms: 5_000,
                deduplication_key: "cluster-dedup".to_owned(),
            }],
            max_parallelism: 1,
        })
        .await
        .expect("distributed batch")
        .into_inner();
    let batch_response = batch
        .message()
        .await
        .expect("batch stream")
        .expect("batch response");
    assert!(batch_response.completed);
    assert!(
        batch_response
            .response
            .and_then(|response| response.distributed)
            .is_some_and(|metadata| metadata.complete)
    );

    let mut failed = servers.pop().expect("third node");
    failed.kill().await.expect("stop partition owner");
    let complete_error = queries
        .execute_query(query(equality("group", "all"), 100, String::new()))
        .await
        .expect_err("complete query fails when a partition is unavailable");
    assert_eq!(complete_error.code(), tonic::Code::Unavailable);

    let mut partial_request = query(equality("group", "all"), 100, String::new());
    partial_request.partial_result_policy = api::PartialResultPolicy::AllowPartial as i32;
    let partial = queries
        .execute_query(partial_request)
        .await
        .expect("explicit partial query")
        .into_inner();
    let partial_metadata = partial.distributed.expect("partial metadata");
    assert!(!partial_metadata.complete);
    assert_eq!(partial_metadata.missing_partitions, vec![2]);

    while let Some(server) = servers.pop() {
        server.shutdown().await.expect("shutdown cluster node");
    }
}

#[tokio::test]
async fn five_process_cluster_hosts_multiple_virtual_partitions_without_duplicate_rows() {
    let ports = [
        free_port(),
        free_port(),
        free_port(),
        free_port(),
        free_port(),
    ];
    let nodes: Vec<_> = ports
        .iter()
        .enumerate()
        .map(|(index, port)| Node {
            id: format!("five-node-{index}"),
            client_endpoint: format!("http://127.0.0.1:{port}"),
            internode_endpoint: format!("http://127.0.0.1:{port}"),
        })
        .collect();
    let topology = Topology {
        cluster_id: Uuid::new_v4(),
        epoch: 11,
        hash_algorithm: HASH_ALGORITHM.to_owned(),
        partition_count: 10,
        nodes,
        owners: (0..10)
            .map(|partition_id| PartitionOwner {
                partition_id,
                node_id: format!("five-node-{}", partition_id % 5),
            })
            .collect(),
    };
    let cluster = TestClusterConfig {
        topology: topology.clone(),
        cursor_signing_key_sha256: "24".repeat(32),
        query_parallelism: 4,
        query_retries: 0,
        partition_timeout_ms: 2_000,
    };
    let mut servers = Vec::new();
    for (index, port) in ports.into_iter().enumerate() {
        servers.push(
            TestServer::start(TestServerOptions {
                listen: format!("127.0.0.1:{port}"),
                node_id: format!("five-node-{index}"),
                collections: vec![collection()],
                cluster: Some(cluster.clone()),
                ..TestServerOptions::default()
            })
            .await
            .expect("start five-node member"),
        );
    }

    for wanted_partition in 0..topology.partition_count {
        let id = (0_u64..)
            .map(|candidate| format!("partition-{wanted_partition}-candidate-{candidate}"))
            .find(|candidate| {
                topology.partition_for_key(Key::String(candidate)).ok() == Some(wanted_partition)
            })
            .expect("find key for partition");
        let owner = topology.owner(wanted_partition).expect("partition owner");
        let owner_index = owner
            .id
            .strip_prefix("five-node-")
            .and_then(|value| value.parse::<usize>().ok())
            .expect("owner index");
        let mut documents = DocumentServiceClient::connect(servers[owner_index].endpoint())
            .await
            .expect("partition document client");
        documents
            .put_document(api::PutDocumentRequest {
                collection: "Clustered".to_owned(),
                document: Some(api::DocumentInput {
                    representation: Some(api::document_input::Representation::Json(
                        serde_json::to_vec(&serde_json::json!({"id": id, "group": "all"}))
                            .expect("partition document JSON"),
                    )),
                }),
                expiration: None,
            })
            .await
            .expect("write partition document");
    }

    let mut request = query(equality("group", "all"), 100, String::new());
    request.topology_epoch = 11;
    let mut queries = QueryServiceClient::connect(servers[0].endpoint())
        .await
        .expect("five-node query client");
    let response = queries
        .execute_query(request)
        .await
        .expect("ten-partition query")
        .into_inner();
    assert_eq!(response.documents.len(), 10);
    let metadata = response.distributed.expect("distributed metadata");
    assert!(metadata.complete);
    assert_eq!(metadata.queried_partitions, (0..10).collect::<Vec<_>>());

    while let Some(server) = servers.pop() {
        server.shutdown().await.expect("shutdown five-node member");
    }
}
