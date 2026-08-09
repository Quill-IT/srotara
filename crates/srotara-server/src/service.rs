use std::collections::{HashMap, HashSet, VecDeque};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;
use std::time::Instant as StdInstant;

use bytes::Bytes;
use chrono::{DateTime, NaiveDate};
use crossbeam_channel::{Receiver as BlockingReceiver, Sender as BlockingSender, TrySendError};
use futures_util::{Stream, StreamExt, stream};
use prost::Message;
use sha2::{Digest, Sha256};
use srotara_api::v1 as api;
use srotara_api::v1::cluster_query_service_server::ClusterQueryService;
use srotara_api::v1::collection_service_server::CollectionService;
use srotara_api::v1::document_service_server::DocumentService;
use srotara_api::v1::function_service_server::FunctionService;
use srotara_api::v1::lifecycle_service_server::LifecycleService;
use srotara_api::v1::query_service_server::QueryService;
use srotara_api::v1::topology_service_server::TopologyService;
use srotara_api::{API_VERSION, STORAGE_FORMAT_VERSION};
use srotara_catalog as catalog;
use srotara_catalog::{Catalog, CatalogError, SchemaError};
use srotara_cluster::{Key as ClusterKey, PartitionRow, Topology, decode_cursor, reduce_page};
use srotara_engine::{
    CompactionReport, Document, DocumentEngine, DocumentField, DocumentMetadata, DocumentValue,
    EngineError, ExpirationInput, PrimaryKey, QueryResult, RowPredicate,
};
use srotara_functions::{
    AbiCardinality, AbiEntry, AbiValueType, ExecutionLimits, FunctionDescriptor, FunctionError,
    FunctionField, FunctionRegistry, RegisteredPredicate, RegistryError, encode_input_frame,
};
use srotara_query::{ComparisonOperator, Expression, QueryBound, QueryValue};
use srotara_storage::{RecordCardinality, RecordValueType, RecordView};
use tokio::sync::{Mutex as AsyncMutex, OwnedSemaphorePermit, Semaphore, mpsc, watch};
use tokio::task::JoinSet;
use tokio::time::{Instant, timeout, timeout_at};
use tokio_stream::wrappers::ReceiverStream;
use tonic::metadata::AsciiMetadataValue;
use tonic::transport::{Channel, ClientTlsConfig, Endpoint};
use tonic::{Code, Request, Response, Status};
use tracing::info;
use uuid::Uuid;

use crate::config::{ClusterConfig, QueryConfig, Role};
use crate::security::{authorize, authorize_admin_plane};

const REQUEST_ID_HEADER: &str = "x-request-id";
const REDIRECT_ENDPOINT_HEADER: &str = "x-srotara-redirect-endpoint";
const PARTITION_ID_HEADER: &str = "x-srotara-partition-id";
const TOPOLOGY_EPOCH_HEADER: &str = "x-srotara-topology-epoch";

#[derive(Clone, Copy, Debug)]
pub(crate) struct ServiceLimits {
    pub performance_sample_rate: u64,
    pub max_bulk_items: usize,
    pub max_bulk_bytes: usize,
    pub point_read_workers: usize,
    pub point_read_queue_capacity: usize,
    pub point_read_batch_size: usize,
    pub point_read_stream_capacity: usize,
}

#[derive(Debug, Default)]
struct PointReadMetrics {
    batches: AtomicU64,
    items: AtomicU64,
    queue_ns: AtomicU64,
    execution_ns: AtomicU64,
    response_wait_ns: AtomicU64,
    largest_batch: AtomicU64,
    rejected: AtomicU64,
}

#[derive(Debug)]
struct PointReadOutput {
    item: Result<api::GetInt64FieldsResponse, Status>,
    _permit: Option<OwnedSemaphorePermit>,
}

#[derive(Debug)]
struct PointReadJob {
    engine: Arc<DocumentEngine>,
    collection: Arc<str>,
    field_id: u16,
    sequence: u64,
    key: i64,
    enqueued: StdInstant,
    request_id: Arc<str>,
    output: mpsc::Sender<PointReadOutput>,
    permit: OwnedSemaphorePermit,
}

#[derive(Debug)]
struct PointReadDispatcherInner {
    sender: BlockingSender<PointReadJob>,
    stop: Arc<AtomicBool>,
    workers: Mutex<Vec<thread::JoinHandle<()>>>,
    metrics: Arc<PointReadMetrics>,
}

impl Drop for PointReadDispatcherInner {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        let workers = self
            .workers
            .get_mut()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for worker in workers.drain(..) {
            let _ = worker.join();
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct PointReadDispatcher {
    inner: Arc<PointReadDispatcherInner>,
}

impl PointReadDispatcher {
    fn new(
        worker_count: usize,
        queue_capacity: usize,
        batch_size: usize,
    ) -> Result<Self, std::io::Error> {
        let (sender, receiver) = crossbeam_channel::bounded(queue_capacity);
        let stop = Arc::new(AtomicBool::new(false));
        let metrics = Arc::new(PointReadMetrics::default());
        let mut workers = Vec::with_capacity(worker_count);
        for index in 0..worker_count {
            let receiver = receiver.clone();
            let stop = Arc::clone(&stop);
            let metrics = Arc::clone(&metrics);
            workers.push(
                thread::Builder::new()
                    .name(format!("srotara-point-read-{index}"))
                    .spawn(move || point_read_worker(receiver, stop, metrics, batch_size))?,
            );
        }
        Ok(Self {
            inner: Arc::new(PointReadDispatcherInner {
                sender,
                stop,
                workers: Mutex::new(workers),
                metrics,
            }),
        })
    }

    fn submit(&self, job: PointReadJob) -> Result<(), PointReadJob> {
        match self.inner.sender.try_send(job) {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(job) | TrySendError::Disconnected(job)) => {
                self.inner.metrics.rejected.fetch_add(1, Ordering::Relaxed);
                Err(job)
            }
        }
    }
}

fn point_read_worker(
    receiver: BlockingReceiver<PointReadJob>,
    stop: Arc<AtomicBool>,
    metrics: Arc<PointReadMetrics>,
    batch_size: usize,
) {
    let mut batch = Vec::with_capacity(batch_size);
    while !stop.load(Ordering::Acquire) {
        let first = match receiver.recv_timeout(Duration::from_millis(10)) {
            Ok(job) => job,
            Err(crossbeam_channel::RecvTimeoutError::Timeout) => continue,
            Err(crossbeam_channel::RecvTimeoutError::Disconnected) => break,
        };
        batch.push(first);
        while batch.len() < batch_size {
            match receiver.try_recv() {
                Ok(job) => batch.push(job),
                Err(_) => break,
            }
        }
        let processed = u64::try_from(batch.len()).unwrap_or(u64::MAX);
        let mut queue_ns = 0_u64;
        let mut execution_ns = 0_u64;
        let mut response_wait_ns = 0_u64;
        for job in batch.drain(..) {
            let execution_started = StdInstant::now();
            queue_ns = queue_ns
                .saturating_add(duration_ns(execution_started.duration_since(job.enqueued)));
            let value = job
                .engine
                .get_int64_field(&job.collection, job.key, job.field_id);
            let item = match value {
                Ok(value) => Ok(api::GetInt64FieldsResponse {
                    sequence: job.sequence,
                    key: job.key,
                    value: Some(api_field_value(value)),
                    error: None,
                }),
                Err(error) => Ok(api::GetInt64FieldsResponse {
                    sequence: job.sequence,
                    key: job.key,
                    value: None,
                    error: Some(engine_error_detail(error, &job.request_id)),
                }),
            };
            execution_ns = execution_ns.saturating_add(duration_ns(execution_started.elapsed()));
            let response_started = StdInstant::now();
            let _ = job.output.blocking_send(PointReadOutput {
                item,
                _permit: Some(job.permit),
            });
            response_wait_ns =
                response_wait_ns.saturating_add(duration_ns(response_started.elapsed()));
        }
        metrics.batches.fetch_add(1, Ordering::Relaxed);
        metrics.items.fetch_add(processed, Ordering::Relaxed);
        metrics.queue_ns.fetch_add(queue_ns, Ordering::Relaxed);
        metrics
            .execution_ns
            .fetch_add(execution_ns, Ordering::Relaxed);
        metrics
            .response_wait_ns
            .fetch_add(response_wait_ns, Ordering::Relaxed);
        metrics
            .largest_batch
            .fetch_max(processed, Ordering::Relaxed);
    }
}

/// Shared state for lifecycle and engine public services.
#[derive(Clone, Debug)]
pub struct ServiceState {
    node_id: Arc<str>,
    ready: Arc<AtomicBool>,
    shutdown: watch::Sender<bool>,
    catalog: Arc<Catalog>,
    document_engine: Arc<DocumentEngine>,
    partition_engines: Arc<HashMap<u32, Arc<DocumentEngine>>>,
    function_registry: Arc<FunctionRegistry>,
    query_config: QueryConfig,
    batch_permits: Arc<Semaphore>,
    query_batches_total: Arc<AtomicU64>,
    batch_queries_total: Arc<AtomicU64>,
    batch_query_failures_total: Arc<AtomicU64>,
    batch_queries_in_flight: Arc<AtomicU64>,
    performance_sample_rate: u64,
    dispatch_sequence: Arc<AtomicU64>,
    sampled_dispatches: Arc<AtomicU64>,
    dispatch_queue_ns: Arc<AtomicU64>,
    dispatch_execution_ns: Arc<AtomicU64>,
    maintenance_permits: Arc<Semaphore>,
    maintenance_operations: Arc<Mutex<HashMap<String, api::StorageMaintenanceOperation>>>,
    max_bulk_items: usize,
    max_bulk_bytes: usize,
    point_reads: PointReadDispatcher,
    point_read_stream_capacity: usize,
    cluster: Option<Arc<ClusterRuntime>>,
}

#[derive(Debug)]
struct ClusterRuntime {
    topology: Arc<Topology>,
    cursor_key: Vec<u8>,
    query_parallelism: usize,
    query_retries: usize,
    partition_timeout: Duration,
    channels: AsyncMutex<HashMap<String, Channel>>,
    partition_permits: Arc<Semaphore>,
    client_tls: Option<ClientTlsConfig>,
}

impl ServiceState {
    /// Creates one node-local service state after catalog recovery.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        node_id: String,
        shutdown: watch::Sender<bool>,
        catalog: Arc<Catalog>,
        document_engine: Arc<DocumentEngine>,
        partition_engines: HashMap<u32, Arc<DocumentEngine>>,
        function_registry: Arc<FunctionRegistry>,
        query_config: QueryConfig,
        cluster_config: Option<ClusterConfig>,
        cluster_client_tls: Option<ClientTlsConfig>,
        limits: ServiceLimits,
    ) -> Result<Self, std::io::Error> {
        let global_batch_parallelism = query_config.global_batch_parallelism;
        let point_reads = PointReadDispatcher::new(
            limits.point_read_workers,
            limits.point_read_queue_capacity,
            limits.point_read_batch_size,
        )?;
        let cluster = cluster_config.map(|config| {
            Arc::new(ClusterRuntime {
                topology: Arc::new(config.topology),
                cursor_key: decode_hex(&config.cursor_signing_key_sha256).unwrap_or_default(),
                query_parallelism: config.query_parallelism,
                query_retries: config.query_retries,
                partition_timeout: Duration::from_millis(config.partition_timeout_ms),
                channels: AsyncMutex::new(HashMap::new()),
                partition_permits: Arc::new(Semaphore::new(config.query_parallelism)),
                client_tls: cluster_client_tls,
            })
        });
        Ok(Self {
            node_id: Arc::from(node_id),
            ready: Arc::new(AtomicBool::new(false)),
            shutdown,
            catalog,
            document_engine,
            partition_engines: Arc::new(partition_engines),
            function_registry,
            query_config,
            batch_permits: Arc::new(Semaphore::new(global_batch_parallelism)),
            query_batches_total: Arc::new(AtomicU64::new(0)),
            batch_queries_total: Arc::new(AtomicU64::new(0)),
            batch_query_failures_total: Arc::new(AtomicU64::new(0)),
            batch_queries_in_flight: Arc::new(AtomicU64::new(0)),
            performance_sample_rate: limits.performance_sample_rate,
            dispatch_sequence: Arc::new(AtomicU64::new(0)),
            sampled_dispatches: Arc::new(AtomicU64::new(0)),
            dispatch_queue_ns: Arc::new(AtomicU64::new(0)),
            dispatch_execution_ns: Arc::new(AtomicU64::new(0)),
            maintenance_permits: Arc::new(Semaphore::new(1)),
            maintenance_operations: Arc::new(Mutex::new(HashMap::new())),
            max_bulk_items: limits.max_bulk_items,
            max_bulk_bytes: limits.max_bulk_bytes,
            point_reads,
            point_read_stream_capacity: limits.point_read_stream_capacity,
            cluster,
        })
    }

    /// Marks the node ready after catalog recovery, listener bind, and health publication.
    pub fn mark_ready(&self) {
        self.ready.store(true, Ordering::Release);
    }

    /// Marks the node not ready before graceful shutdown.
    pub fn mark_not_ready(&self) {
        self.ready.store(false, Ordering::Release);
    }

    /// Whether all current readiness gates have completed.
    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    fn request_id<T>(&self, request: &Request<T>) -> String {
        request
            .metadata()
            .get(REQUEST_ID_HEADER)
            .and_then(|value| value.to_str().ok())
            .filter(|value| valid_correlation_id(value))
            .map_or_else(|| Uuid::new_v4().to_string(), ToOwned::to_owned)
    }

    fn response<T>(&self, body: T, request_id: &str) -> Response<T> {
        let mut response = Response::new(body);
        if let Ok(value) = request_id.parse() {
            response.metadata_mut().insert(REQUEST_ID_HEADER, value);
        }
        response
    }

    async fn catalog_call<T, F>(&self, request_id: &str, operation: F) -> Result<T, Status>
    where
        T: Send + 'static,
        F: FnOnce(&Catalog) -> Result<T, CatalogError> + Send + 'static,
    {
        let catalog = Arc::clone(&self.catalog);
        let result = tokio::task::spawn_blocking(move || operation(&catalog))
            .await
            .map_err(|_| {
                typed_status(
                    Code::Internal,
                    api::ErrorCode::Internal,
                    "catalog worker failed",
                    request_id.to_owned(),
                    false,
                )
            })?;
        result.map_err(|error| catalog_status(error, request_id))
    }

    async fn engine_call<T, F>(&self, request_id: &str, operation: F) -> Result<T, Status>
    where
        T: Send + 'static,
        F: FnOnce(&DocumentEngine) -> Result<T, EngineError> + Send + 'static,
    {
        let engine = Arc::clone(&self.document_engine);
        let sample = self.performance_sample_rate != 0
            && self
                .dispatch_sequence
                .fetch_add(1, Ordering::Relaxed)
                .is_multiple_of(self.performance_sample_rate);
        let submitted = sample.then(Instant::now);
        let result = tokio::task::spawn_blocking(move || {
            let started = sample.then(Instant::now);
            let queue_ns = started
                .zip(submitted)
                .map(|(started, submitted)| duration_ns(started.duration_since(submitted)));
            let result = operation(&engine);
            let execution_ns = started.map(|started| duration_ns(started.elapsed()));
            (result, queue_ns, execution_ns)
        })
        .await
        .map_err(|_| {
            typed_status(
                Code::Internal,
                api::ErrorCode::Internal,
                "document worker failed",
                request_id.to_owned(),
                false,
            )
        })?;
        let (result, queue_ns, execution_ns) = result;
        if let (Some(queue_ns), Some(execution_ns)) = (queue_ns, execution_ns) {
            self.sampled_dispatches.fetch_add(1, Ordering::Relaxed);
            self.dispatch_queue_ns
                .fetch_add(queue_ns, Ordering::Relaxed);
            self.dispatch_execution_ns
                .fetch_add(execution_ns, Ordering::Relaxed);
        }
        result.map_err(|error| engine_status(error, request_id))
    }

    async fn partition_engine_call<T, F>(
        &self,
        partition_id: u32,
        request_id: &str,
        operation: F,
    ) -> Result<T, Status>
    where
        T: Send + 'static,
        F: FnOnce(&DocumentEngine) -> Result<T, EngineError> + Send + 'static,
    {
        let engine = self
            .partition_engines
            .get(&partition_id)
            .cloned()
            .ok_or_else(|| {
                typed_status(
                    Code::FailedPrecondition,
                    api::ErrorCode::TopologyChanged,
                    "partition is not hosted by this node",
                    request_id.to_owned(),
                    true,
                )
            })?;
        let result = tokio::task::spawn_blocking(move || operation(&engine))
            .await
            .map_err(|_| {
                typed_status(
                    Code::Internal,
                    api::ErrorCode::Internal,
                    "partition worker failed",
                    request_id.to_owned(),
                    false,
                )
            })?;
        result.map_err(|error| engine_status(error, request_id))
    }

    fn engine_for_key(
        &self,
        key: &PrimaryKey,
        request_id: &str,
    ) -> Result<Arc<DocumentEngine>, Status> {
        let Some(cluster) = &self.cluster else {
            return Ok(Arc::clone(&self.document_engine));
        };
        let routing_key = match key {
            PrimaryKey::String(value) => ClusterKey::String(value),
            PrimaryKey::Int64(value) => ClusterKey::Int64(*value),
            PrimaryKey::Bytes(value) => ClusterKey::Bytes(value),
        };
        let partition_id = cluster
            .topology
            .partition_for_key(routing_key)
            .map_err(|_| {
                typed_status(
                    Code::Internal,
                    api::ErrorCode::Internal,
                    "cluster routing failed",
                    request_id.to_owned(),
                    false,
                )
            })?;
        let owner = cluster.topology.owner(partition_id).map_err(|_| {
            typed_status(
                Code::Internal,
                api::ErrorCode::Internal,
                "partition owner is unavailable",
                request_id.to_owned(),
                false,
            )
        })?;
        if owner.id.as_str() != self.node_id.as_ref() {
            return Err(redirect_status(
                partition_id,
                cluster.topology.epoch,
                &owner.client_endpoint,
                request_id,
            ));
        }
        self.partition_engines
            .get(&partition_id)
            .cloned()
            .ok_or_else(|| {
                typed_status(
                    Code::FailedPrecondition,
                    api::ErrorCode::TopologyChanged,
                    "local partition is unavailable",
                    request_id.to_owned(),
                    true,
                )
            })
    }

    pub(crate) async fn dispatch_int64_point_read(
        &self,
        collection: Arc<str>,
        key: i64,
        field_id: u16,
        sequence: u64,
        request_id: Arc<str>,
    ) -> Result<api::GetInt64FieldsResponse, Status> {
        let engine = self.engine_for_key(&PrimaryKey::Int64(key), &request_id)?;
        let (output, mut response) = mpsc::channel(1);
        let permit = Arc::new(Semaphore::new(1))
            .acquire_owned()
            .await
            .map_err(|_| {
                typed_status(
                    Code::Unavailable,
                    api::ErrorCode::PartitionUnavailable,
                    "point-read response channel is unavailable",
                    request_id.to_string(),
                    true,
                )
            })?;
        let job = PointReadJob {
            engine,
            collection,
            field_id,
            sequence,
            key,
            enqueued: StdInstant::now(),
            request_id: Arc::clone(&request_id),
            output,
            permit,
        };
        if self.point_reads.submit(job).is_err() {
            return Err(typed_status(
                Code::ResourceExhausted,
                api::ErrorCode::ResourceExhausted,
                "point-read dispatcher is at capacity",
                request_id.to_string(),
                true,
            ));
        }
        response
            .recv()
            .await
            .ok_or_else(|| {
                typed_status(
                    Code::Unavailable,
                    api::ErrorCode::PartitionUnavailable,
                    "point-read worker stopped before producing a response",
                    request_id.to_string(),
                    true,
                )
            })?
            .item
    }

    async fn keyed_engine_call<T, F>(
        &self,
        key: &PrimaryKey,
        request_id: &str,
        operation: F,
    ) -> Result<T, Status>
    where
        T: Send + 'static,
        F: FnOnce(&DocumentEngine) -> Result<T, EngineError> + Send + 'static,
    {
        let engine = self.engine_for_key(key, request_id)?;
        let result = tokio::task::spawn_blocking(move || operation(&engine))
            .await
            .map_err(|_| {
                typed_status(
                    Code::Internal,
                    api::ErrorCode::Internal,
                    "document worker failed",
                    request_id.to_owned(),
                    false,
                )
            })?;
        result.map_err(|error| engine_status(error, request_id))
    }

    async fn function_call<T, F>(&self, request_id: &str, operation: F) -> Result<T, Status>
    where
        T: Send + 'static,
        F: FnOnce(&FunctionRegistry) -> Result<T, RegistryError> + Send + 'static,
    {
        let registry = Arc::clone(&self.function_registry);
        let result = tokio::task::spawn_blocking(move || operation(&registry))
            .await
            .map_err(|_| {
                typed_status(
                    Code::Internal,
                    api::ErrorCode::Internal,
                    "function registry worker failed",
                    request_id.to_owned(),
                    false,
                )
            })?;
        result.map_err(|error| function_status(error, request_id))
    }

    fn topology_snapshot(&self, request_id: String) -> Result<api::TopologySnapshot, Status> {
        let cluster = self.cluster.as_ref().ok_or_else(|| {
            typed_status(
                Code::FailedPrecondition,
                api::ErrorCode::FailedPrecondition,
                "cluster mode is not configured",
                request_id.clone(),
                false,
            )
        })?;
        Ok(api_topology(&cluster.topology, request_id))
    }

    async fn execute_distributed_query(
        &self,
        mut query: api::ExecuteQueryRequest,
        request_id: &str,
        authorization: Option<AsciiMetadataValue>,
    ) -> Result<api::QueryResponse, Status> {
        let cluster = Arc::clone(self.cluster.as_ref().ok_or_else(|| {
            typed_status(
                Code::FailedPrecondition,
                api::ErrorCode::FailedPrecondition,
                "cluster mode is not configured",
                request_id.to_owned(),
                false,
            )
        })?);
        let consistency = api::ConsistencyLevel::try_from(query.consistency)
            .unwrap_or(api::ConsistencyLevel::Unspecified);
        let consistency = match consistency {
            api::ConsistencyLevel::Unspecified | api::ConsistencyLevel::Primary => {
                api::ConsistencyLevel::Primary
            }
            api::ConsistencyLevel::ReadYourWrites => api::ConsistencyLevel::ReadYourWrites,
            api::ConsistencyLevel::AvailabilityStale => {
                return Err(typed_status(
                    Code::FailedPrecondition,
                    api::ErrorCode::ConsistencyUnavailable,
                    "stale-replica consistency requires replication",
                    request_id.to_owned(),
                    false,
                ));
            }
        };
        if query.topology_epoch != 0 && query.topology_epoch != cluster.topology.epoch {
            return Err(typed_status(
                Code::Aborted,
                api::ErrorCode::TopologyChanged,
                "topology epoch changed",
                request_id.to_owned(),
                true,
            ));
        }
        let partial_policy = api::PartialResultPolicy::try_from(query.partial_result_policy)
            .unwrap_or(api::PartialResultPolicy::Unspecified);
        let allow_partial = partial_policy == api::PartialResultPolicy::AllowPartial;
        let prepared = prepare_query(query.clone()).map_err(|reason| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::InvalidArgument,
                reason,
                request_id.to_owned(),
                false,
            )
        })?;
        let cursor = if prepared.cursor.is_some() {
            Some(
                decode_cursor(
                    prepared.cursor.as_deref().unwrap_or_default(),
                    cluster.topology.cluster_id,
                    cluster.topology.epoch,
                    &cluster.cursor_key,
                )
                .map_err(|_| {
                    typed_status(
                        Code::InvalidArgument,
                        api::ErrorCode::CursorInvalid,
                        "distributed cursor is invalid or stale",
                        request_id.to_owned(),
                        false,
                    )
                })?,
            )
        } else {
            None
        };
        query.cursor.clear();
        query.limit = u32::try_from(prepared.limit.saturating_add(1)).unwrap_or(u32::MAX);
        query.topology_epoch = cluster.topology.epoch;
        query.consistency = consistency as i32;

        let mut partitions = pruned_partition(
            &cluster.topology,
            &self.catalog,
            &prepared.collection,
            query.expression.as_ref(),
            request_id,
        )?
        .map_or_else(
            || (0..cluster.topology.partition_count).collect(),
            |partition_id| vec![partition_id],
        );
        if let Some(position) = cursor {
            partitions.retain(|partition_id| *partition_id >= position.partition_id);
        }
        let parallelism = cluster.query_parallelism;
        let query_template = query;
        let results = stream::iter(partitions.iter().copied())
            .map(|partition_id| {
                let state = self.clone();
                let query = query_template.clone();
                let authorization = authorization.clone();
                async move {
                    let after_document_id = cursor
                        .filter(|position| position.partition_id == partition_id)
                        .map_or(0, |position| position.document_id);
                    let result = state
                        .execute_partition_map(
                            partition_id,
                            after_document_id,
                            query,
                            request_id,
                            authorization,
                        )
                        .await;
                    (partition_id, result)
                }
            })
            .buffer_unordered(parallelism)
            .collect::<Vec<_>>()
            .await;

        let mut pages = Vec::new();
        let mut errors = Vec::new();
        let mut completed = Vec::new();
        let mut aggregate = api::QueryExplain::default();
        let mut received_bytes = 0_u64;
        for (partition_id, result) in results {
            match result {
                Ok(response) => {
                    completed.push(partition_id);
                    if let Some(explain) = response.explain {
                        add_explain(&mut aggregate, &explain);
                    }
                    let mut page = Vec::with_capacity(response.documents.len());
                    for document in response.documents {
                        let value =
                            if prepared.response_format == api::DocumentResponseFormat::Typed {
                                document
                                    .typed_document
                                    .ok_or_else(|| {
                                        typed_status(
                                            Code::DataLoss,
                                            api::ErrorCode::StorageCorruption,
                                            "partition omitted typed document",
                                            request_id.to_owned(),
                                            false,
                                        )
                                    })?
                                    .encode_to_vec()
                            } else {
                                document.document_json
                            };
                        received_bytes = received_bytes
                            .saturating_add(u64::try_from(value.len()).unwrap_or(u64::MAX));
                        page.push(PartitionRow {
                            partition_id: document.partition_id,
                            document_id: document.document_id,
                            value,
                        });
                    }
                    pages.push(page);
                }
                Err(status) => errors.push(api::PartitionError {
                    partition_id,
                    code: status_error_code(&status) as i32,
                    reason: safe_partition_reason(&status),
                    retryable: matches!(status.code(), Code::Unavailable | Code::Aborted),
                }),
            }
        }
        if !errors.is_empty() && !allow_partial {
            return Err(typed_status(
                Code::Unavailable,
                api::ErrorCode::PartitionUnavailable,
                "one or more query partitions are unavailable",
                request_id.to_owned(),
                true,
            ));
        }
        let reduced = reduce_page(
            cluster.topology.cluster_id,
            cluster.topology.epoch,
            pages,
            prepared.limit,
            cursor,
            &cluster.cursor_key,
        )
        .map_err(|_| {
            typed_status(
                Code::Internal,
                api::ErrorCode::Internal,
                "distributed result reduction failed",
                request_id.to_owned(),
                false,
            )
        })?;
        let missing_partitions = errors
            .iter()
            .map(|error| error.partition_id)
            .collect::<Vec<_>>();
        let rows_buffered = u64::try_from(reduced.rows.len()).unwrap_or(u64::MAX);
        aggregate.returned_documents = rows_buffered;
        aggregate.partitions_planned = u32::try_from(partitions.len()).unwrap_or(u32::MAX);
        aggregate.partitions_completed = u32::try_from(completed.len()).unwrap_or(u32::MAX);
        aggregate.coordinator_rows_buffered = rows_buffered;
        aggregate.coordinator_bytes_received = received_bytes;
        let (documents, typed_documents) =
            if prepared.response_format == api::DocumentResponseFormat::Typed {
                let typed = reduced
                    .rows
                    .into_iter()
                    .map(|row| {
                        api::TypedDocument::decode(row.value.as_slice()).map_err(|_| {
                            typed_status(
                                Code::DataLoss,
                                api::ErrorCode::StorageCorruption,
                                "partition typed document is malformed",
                                request_id.to_owned(),
                                false,
                            )
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                (Vec::new(), typed)
            } else {
                (
                    reduced.rows.into_iter().map(|row| row.value).collect(),
                    Vec::new(),
                )
            };
        Ok(api::QueryResponse {
            documents,
            explain: prepared.include_explain.then_some(aggregate),
            request_id: request_id.to_owned(),
            next_cursor: reduced.next_cursor.unwrap_or_default(),
            distributed: Some(api::DistributedQueryMetadata {
                complete: errors.is_empty(),
                topology_epoch: cluster.topology.epoch,
                consistency: consistency as i32,
                queried_partitions: partitions,
                missing_partitions,
                partition_errors: errors,
                retry_count: u32::try_from(cluster.query_retries).unwrap_or(u32::MAX),
            }),
            typed_documents,
        })
    }

    async fn execute_partition_map(
        &self,
        partition_id: u32,
        after_document_id: u64,
        query: api::ExecuteQueryRequest,
        request_id: &str,
        _authorization: Option<AsciiMetadataValue>,
    ) -> Result<api::PartitionQueryResponse, Status> {
        let cluster = self
            .cluster
            .as_ref()
            .ok_or_else(|| Status::failed_precondition("cluster disabled"))?;
        let _permit = timeout(
            cluster.partition_timeout,
            Arc::clone(&cluster.partition_permits).acquire_owned(),
        )
        .await
        .map_err(|_| Status::resource_exhausted("partition admission timed out"))?
        .map_err(|_| Status::unavailable("partition admission closed"))?;
        let owner = cluster
            .topology
            .owner(partition_id)
            .map_err(|_| Status::invalid_argument("partition does not exist"))?;
        let payload = api::ExecutePartitionQueryRequest {
            partition_id,
            topology_epoch: cluster.topology.epoch,
            query: Some(query),
            after_document_id,
        };
        if owner.id.as_str() == self.node_id.as_ref() {
            return self.execute_local_partition_map(payload, request_id).await;
        }
        let channel = self.cluster_channel(&owner.internode_endpoint).await?;
        let mut attempts = 0_usize;
        loop {
            let mut request = Request::new(payload.clone());
            if let Ok(value) = request_id.parse() {
                request.metadata_mut().insert(REQUEST_ID_HEADER, value);
            }
            let mut client =
                api::cluster_query_service_client::ClusterQueryServiceClient::new(channel.clone());
            let result = timeout(
                cluster.partition_timeout,
                client.execute_partition_query(request),
            )
            .await;
            match result {
                Ok(Ok(response)) => return Ok(response.into_inner()),
                Ok(Err(status))
                    if attempts < cluster.query_retries && status.code() == Code::Unavailable =>
                {
                    attempts = attempts.saturating_add(1);
                }
                Ok(Err(status)) => return Err(status),
                Err(_) if attempts < cluster.query_retries => {
                    attempts = attempts.saturating_add(1);
                }
                Err(_) => return Err(Status::deadline_exceeded("partition query timed out")),
            }
        }
    }

    async fn execute_local_partition_map(
        &self,
        input: api::ExecutePartitionQueryRequest,
        request_id: &str,
    ) -> Result<api::PartitionQueryResponse, Status> {
        let partition_id = input.partition_id;
        let epoch = input.topology_epoch;
        let after_document_id = input.after_document_id;
        let query = input
            .query
            .ok_or_else(|| Status::invalid_argument("partition query missing"))?;
        let prepared = prepare_query(query).map_err(Status::invalid_argument)?;
        let response_format = prepared.response_format;
        let cancellation = Arc::new(AtomicBool::new(false));
        let _guard = CancellationGuard(Arc::clone(&cancellation));
        let registry = Arc::clone(&self.function_registry);
        let catalog = Arc::clone(&self.catalog);
        let result = self
            .partition_engine_call(partition_id, request_id, move |engine| {
                execute_prepared_query_after(
                    engine,
                    &registry,
                    &catalog,
                    prepared,
                    cancellation,
                    after_document_id,
                )
            })
            .await?;
        let has_more = result.next_cursor.is_some();
        let documents = result
            .documents
            .into_iter()
            .map(|document| {
                let document_id = document.metadata.document_id;
                if response_format == api::DocumentResponseFormat::Typed {
                    Ok(api::PartitionDocument {
                        partition_id,
                        document_id,
                        document_json: Vec::new(),
                        typed_document: Some(api_typed_document(document.fields)),
                    })
                } else {
                    Ok(api::PartitionDocument {
                        partition_id,
                        document_id,
                        document_json: document.to_json()?,
                        typed_document: None,
                    })
                }
            })
            .collect::<Result<Vec<_>, EngineError>>()
            .map_err(|error| engine_status(error, request_id))?;
        Ok(api::PartitionQueryResponse {
            partition_id,
            topology_epoch: epoch,
            documents,
            explain: Some(api_query_explain(result.explain)),
            has_more,
            request_id: request_id.to_owned(),
        })
    }

    async fn cluster_channel(&self, endpoint: &str) -> Result<Channel, Status> {
        let cluster = self
            .cluster
            .as_ref()
            .ok_or_else(|| Status::failed_precondition("cluster disabled"))?;
        if let Some(channel) = cluster.channels.lock().await.get(endpoint).cloned() {
            return Ok(channel);
        }
        let mut channel_endpoint = Endpoint::from_shared(endpoint.to_owned())
            .map_err(|_| Status::failed_precondition("invalid internode endpoint"))?
            .connect_timeout(cluster.partition_timeout)
            .timeout(cluster.partition_timeout);
        if endpoint.starts_with("https://") {
            channel_endpoint = channel_endpoint
                .tls_config(cluster.client_tls.clone().ok_or_else(|| {
                    Status::failed_precondition("internode TLS identity is unavailable")
                })?)
                .map_err(|_| Status::failed_precondition("internode TLS configuration failed"))?;
        }
        let channel = channel_endpoint
            .connect()
            .await
            .map_err(|_| Status::unavailable("partition owner is unavailable"))?;
        cluster
            .channels
            .lock()
            .await
            .insert(endpoint.to_owned(), channel.clone());
        Ok(channel)
    }
}

#[tonic::async_trait]
impl TopologyService for ServiceState {
    type WatchTopologyStream =
        Pin<Box<dyn Stream<Item = Result<api::TopologySnapshot, Status>> + Send + 'static>>;

    async fn get_topology(
        &self,
        request: Request<api::GetTopologyRequest>,
    ) -> Result<Response<api::TopologySnapshot>, Status> {
        authorize(&request, Role::Reader, "topology.get")?;
        let request_id = self.request_id(&request);
        let expected = request.get_ref().expected_cluster_id.as_str();
        let snapshot = self.topology_snapshot(request_id.clone())?;
        if !expected.is_empty() && expected != snapshot.cluster_id {
            return Err(typed_status(
                Code::FailedPrecondition,
                api::ErrorCode::TopologyChanged,
                "seed belongs to a different cluster",
                request_id,
                false,
            ));
        }
        Ok(self.response(snapshot, &request_id))
    }

    async fn watch_topology(
        &self,
        request: Request<api::WatchTopologyRequest>,
    ) -> Result<Response<Self::WatchTopologyStream>, Status> {
        authorize(&request, Role::Reader, "topology.watch")?;
        let request_id = self.request_id(&request);
        let expected = request.get_ref().expected_cluster_id.as_str();
        let after_epoch = request.get_ref().after_epoch;
        let snapshot = self.topology_snapshot(request_id.clone())?;
        if !expected.is_empty() && expected != snapshot.cluster_id {
            return Err(typed_status(
                Code::FailedPrecondition,
                api::ErrorCode::TopologyChanged,
                "seed belongs to a different cluster",
                request_id,
                false,
            ));
        }
        let stream = async_stream::stream! {
            if snapshot.epoch > after_epoch {
                yield Ok(snapshot);
            }
            std::future::pending::<()>().await;
        };
        Ok(self.response(Box::pin(stream), &request_id))
    }
}

#[tonic::async_trait]
impl ClusterQueryService for ServiceState {
    async fn execute_partition_query(
        &self,
        request: Request<api::ExecutePartitionQueryRequest>,
    ) -> Result<Response<api::PartitionQueryResponse>, Status> {
        authorize(&request, Role::Admin, "cluster.query_partition")?;
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let cluster = self.cluster.as_ref().ok_or_else(|| {
            typed_status(
                Code::FailedPrecondition,
                api::ErrorCode::FailedPrecondition,
                "cluster mode is not configured",
                request_id.clone(),
                false,
            )
        })?;
        let _permit = timeout(
            cluster.partition_timeout,
            Arc::clone(&cluster.partition_permits).acquire_owned(),
        )
        .await
        .map_err(|_| Status::resource_exhausted("partition admission timed out"))?
        .map_err(|_| Status::unavailable("partition admission closed"))?;
        if input.topology_epoch != cluster.topology.epoch {
            return Err(typed_status(
                Code::Aborted,
                api::ErrorCode::TopologyChanged,
                "topology epoch changed",
                request_id,
                true,
            ));
        }
        let owner = cluster.topology.owner(input.partition_id).map_err(|_| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::InvalidArgument,
                "partition does not exist",
                request_id.clone(),
                false,
            )
        })?;
        if owner.id.as_str() != self.node_id.as_ref() {
            return Err(typed_status(
                Code::FailedPrecondition,
                api::ErrorCode::TopologyChanged,
                "partition is owned by another node",
                request_id,
                true,
            ));
        }
        let response = self.execute_local_partition_map(input, &request_id).await?;
        Ok(self.response(response, &request_id))
    }
}

#[tonic::async_trait]
impl LifecycleService for ServiceState {
    async fn get_server_info(
        &self,
        request: Request<api::GetServerInfoRequest>,
    ) -> Result<Response<api::ServerInfo>, Status> {
        authorize(&request, Role::Reader, "lifecycle.server_info")?;
        let request_id = self.request_id(&request);
        info!(request_id, rpc = "GetServerInfo", "request_completed");
        Ok(self.response(
            api::ServerInfo {
                product: "srotara".to_owned(),
                version: env!("CARGO_PKG_VERSION").to_owned(),
                commit: env!("SROTARA_BUILD_COMMIT").to_owned(),
                target: env!("SROTARA_BUILD_TARGET").to_owned(),
                profile: env!("SROTARA_BUILD_PROFILE").to_owned(),
                api_version: API_VERSION,
                storage_format_version: STORAGE_FORMAT_VERSION,
                node_id: self.node_id.to_string(),
                capabilities: vec![
                    "grpc-health-v1".to_owned(),
                    "lifecycle-v1".to_owned(),
                    "typed-errors-v1".to_owned(),
                    "storage-format-v1".to_owned(),
                    "mmap-catalog-v1".to_owned(),
                    "collection-admin-v1".to_owned(),
                    "yaml-bootstrap-v1".to_owned(),
                    "document-crud-v1".to_owned(),
                    "document-json-v1".to_owned(),
                    "document-typed-v1".to_owned(),
                    "int64-field-fast-path-v1".to_owned(),
                    "int64-field-stream-v1".to_owned(),
                    "resp3-point-read-preview-v1".to_owned(),
                    "bulk-ingestion-v1".to_owned(),
                    "cache-async-v1".to_owned(),
                    "query-equality-boolean-v1".to_owned(),
                    "query-range-residual-v1".to_owned(),
                    "query-pagination-v1".to_owned(),
                    "ttl-cleanup-v1".to_owned(),
                    "query-correlated-batch-v1".to_owned(),
                    "query-streaming-backpressure-v1".to_owned(),
                    "storage-manifest-v1".to_owned(),
                    "storage-maintenance-v1".to_owned(),
                    "function-admin-v1".to_owned(),
                    "wasm-row-predicate-v1".to_owned(),
                ],
                request_id: request_id.clone(),
                durability_mode: "CACHE_ASYNC".to_owned(),
            },
            &request_id,
        ))
    }

    async fn liveness(
        &self,
        request: Request<api::HealthRequest>,
    ) -> Result<Response<api::HealthResponse>, Status> {
        authorize(&request, Role::Reader, "lifecycle.liveness")?;
        let request_id = self.request_id(&request);
        Ok(self.response(
            api::HealthResponse {
                serving: true,
                status: "alive".to_owned(),
                node_id: self.node_id.to_string(),
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn readiness(
        &self,
        request: Request<api::HealthRequest>,
    ) -> Result<Response<api::HealthResponse>, Status> {
        authorize(&request, Role::Reader, "lifecycle.readiness")?;
        let request_id = self.request_id(&request);
        let ready = self.is_ready();
        let response = api::HealthResponse {
            serving: ready,
            status: if ready { "ready" } else { "not_ready" }.to_owned(),
            node_id: self.node_id.to_string(),
            request_id: request_id.clone(),
        };
        if ready {
            Ok(self.response(response, &request_id))
        } else {
            Err(Status::unavailable("server is not ready"))
        }
    }

    async fn shutdown(
        &self,
        request: Request<api::ShutdownRequest>,
    ) -> Result<Response<api::ShutdownResponse>, Status> {
        authorize_admin_plane(&request)?;
        authorize(&request, Role::Admin, "lifecycle.shutdown")?;
        let request_id = self.request_id(&request);
        let reason = request.get_ref().reason.clone();
        self.mark_not_ready();
        let accepted = self.shutdown.send(true).is_ok();
        info!(request_id, reason, accepted, "graceful_shutdown_requested");
        Ok(self.response(
            api::ShutdownResponse {
                accepted,
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }
}

#[tonic::async_trait]
impl CollectionService for ServiceState {
    async fn create_collection(
        &self,
        request: Request<api::CreateCollectionRequest>,
    ) -> Result<Response<api::CollectionResponse>, Status> {
        authorize(&request, Role::Admin, "collection.create")?;
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let definition = collection_definition(input.collection).map_err(|reason| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::SchemaViolation,
                reason,
                request_id.clone(),
                false,
            )
        })?;
        let idempotency_key = input.idempotency_key;
        let result = self
            .catalog_call(&request_id, move |catalog| {
                catalog.create(&definition, &idempotency_key)
            })
            .await?;
        info!(
            request_id,
            collection_id = %result.collection_id,
            collection = result.name,
            operation = "create_collection",
            "request_completed"
        );
        Ok(self.response(
            api::CollectionResponse {
                collection: Some(collection_descriptor(result)),
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn get_collection(
        &self,
        request: Request<api::GetCollectionRequest>,
    ) -> Result<Response<api::CollectionResponse>, Status> {
        authorize(&request, Role::Admin, "collection.get")?;
        let request_id = self.request_id(&request);
        let name = request.into_inner().name;
        let descriptor = self
            .catalog_call(&request_id, move |catalog| catalog.get(&name))
            .await?;
        Ok(self.response(
            api::CollectionResponse {
                collection: Some(collection_descriptor(descriptor)),
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn list_collections(
        &self,
        request: Request<api::ListCollectionsRequest>,
    ) -> Result<Response<api::ListCollectionsResponse>, Status> {
        authorize(&request, Role::Admin, "collection.list")?;
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let page_size = if input.page_size == 0 {
            100
        } else {
            usize::try_from(input.page_size).map_err(|_| {
                typed_status(
                    Code::InvalidArgument,
                    api::ErrorCode::InvalidArgument,
                    "page size is invalid",
                    request_id.clone(),
                    false,
                )
            })?
        };
        let page_token = (!input.page_token.is_empty()).then_some(input.page_token);
        let page = self
            .catalog_call(&request_id, move |catalog| {
                catalog.list(page_size, page_token.as_deref())
            })
            .await?;
        Ok(self.response(
            api::ListCollectionsResponse {
                collections: page
                    .collections
                    .into_iter()
                    .map(collection_descriptor)
                    .collect(),
                next_page_token: page.next_page_token.unwrap_or_default(),
                catalog_generation: page.generation,
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn update_collection_expiration(
        &self,
        request: Request<api::UpdateCollectionExpirationRequest>,
    ) -> Result<Response<api::CollectionResponse>, Status> {
        authorize(&request, Role::Admin, "collection.update_expiration")?;
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let expiration = expiration_policy(input.expiration).map_err(|reason| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::SchemaViolation,
                reason,
                request_id.clone(),
                false,
            )
        })?;
        let descriptor = self
            .catalog_call(&request_id, move |catalog| {
                catalog.update_expiration(
                    &input.name,
                    input.expected_config_version,
                    expiration,
                    &input.idempotency_key,
                )
            })
            .await?;
        Ok(self.response(
            api::CollectionResponse {
                collection: Some(collection_descriptor(descriptor)),
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn delete_collection(
        &self,
        request: Request<api::DeleteCollectionRequest>,
    ) -> Result<Response<api::CollectionOperation>, Status> {
        authorize(&request, Role::Admin, "collection.delete")?;
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let operation = self
            .catalog_call(&request_id, move |catalog| {
                catalog.delete(&input.name, &input.idempotency_key)
            })
            .await?;
        Ok(self.response(
            collection_operation(operation, request_id.clone()),
            &request_id,
        ))
    }

    async fn get_collection_operation(
        &self,
        request: Request<api::GetCollectionOperationRequest>,
    ) -> Result<Response<api::CollectionOperation>, Status> {
        authorize(&request, Role::Admin, "collection.operation.get")?;
        let request_id = self.request_id(&request);
        let operation_id = request.into_inner().operation_id;
        let operation = self
            .catalog_call(&request_id, move |catalog| catalog.operation(&operation_id))
            .await?;
        Ok(self.response(
            collection_operation(operation, request_id.clone()),
            &request_id,
        ))
    }

    async fn get_collection_status(
        &self,
        request: Request<api::GetCollectionStatusRequest>,
    ) -> Result<Response<api::CollectionStatus>, Status> {
        authorize(&request, Role::Admin, "collection.status.get")?;
        let request_id = self.request_id(&request);
        let name = request.into_inner().name;
        let catalog_name = name.clone();
        let status = self
            .catalog_call(&request_id, move |catalog| {
                catalog.collection_status(&catalog_name)
            })
            .await?;
        let storage = self
            .engine_call(&request_id, move |engine| engine.status(&name))
            .await?;
        Ok(self.response(
            api::CollectionStatus {
                collection_id: status.collection_id.to_string(),
                name: status.name,
                ready: status.ready,
                manifest_generation: status.manifest_generation,
                config_version: status.config_version,
                visible_sequence: storage.visible_sequence,
                durable_sequence: storage.durable_sequence,
                mutable_segment_state: format!("mapped-generation-{}", storage.generation),
                index_state: if storage.secondary_quarantined {
                    "secondary-quarantined".to_owned()
                } else {
                    "primary-secondary-ready".to_owned()
                },
                pending_reclamation: status
                    .pending_reclamation
                    .saturating_add(storage.pending_reclamation_files),
                degraded_reason: storage
                    .degraded_reason
                    .or(status.degraded_reason)
                    .unwrap_or_default(),
                expired_documents_cleaned: storage.expired_documents_cleaned,
                sealed_generations: storage.sealed_generations,
                compactions_completed: storage.compactions_completed,
                compaction_bytes_reclaimed: storage.compaction_bytes_reclaimed,
                secondary_quarantined: storage.secondary_quarantined,
                disk_pressure_read_only: storage.disk_pressure_read_only,
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn get_storage_status(
        &self,
        request: Request<api::GetStorageStatusRequest>,
    ) -> Result<Response<api::StorageStatus>, Status> {
        authorize(&request, Role::Admin, "storage.status.get")?;
        let request_id = self.request_id(&request);
        let status = self
            .catalog_call(&request_id, Catalog::storage_status)
            .await?;
        let performance = self.document_engine.performance_snapshot();
        Ok(self.response(
            api::StorageStatus {
                catalog_generation: status.catalog_generation,
                collection_count: status.collection_count,
                mapped_bytes: status.mapped_bytes,
                mapped_file_count: status.mapped_file_count,
                storage_format_version: status.storage_format_version,
                durability_mode: status.durability_mode.to_owned(),
                request_id: request_id.clone(),
                active_manifest_file_bytes: status.active_manifest_file_bytes,
                query_batches_total: self.query_batches_total.load(Ordering::Relaxed),
                batch_queries_total: self.batch_queries_total.load(Ordering::Relaxed),
                batch_query_failures_total: self.batch_query_failures_total.load(Ordering::Relaxed),
                batch_queries_in_flight: self.batch_queries_in_flight.load(Ordering::Relaxed),
                engine_performance: Some(api::EnginePerformanceMetrics {
                    sample_rate: performance.sample_rate,
                    sampled_key_reads: performance.sampled_key_reads,
                    sampled_queries: performance.sampled_queries,
                    collection_lookup_ns: performance.collection_lookup_ns,
                    key_encoding_ns: performance.key_encoding_ns,
                    primary_lookup_ns: performance.primary_lookup_ns,
                    primary_generation_probes: performance.primary_generation_probes,
                    record_validation_ns: performance.record_validation_ns,
                    record_loading_ns: performance.record_loading_ns,
                    query_planning_ns: performance.query_planning_ns,
                    query_cursor_ns: performance.query_cursor_ns,
                    candidate_generation_ns: performance.candidate_generation_ns,
                    document_resolution_ns: performance.document_resolution_ns,
                    predicate_ns: performance.predicate_ns,
                    serialization_ns: performance.serialization_ns,
                    sampled_dispatches: self.sampled_dispatches.load(Ordering::Relaxed),
                    dispatch_queue_ns: self.dispatch_queue_ns.load(Ordering::Relaxed),
                    dispatch_execution_ns: self.dispatch_execution_ns.load(Ordering::Relaxed),
                    state_lock_wait_ns: performance.state_lock_wait_ns,
                    state_lock_hold_ns: performance.state_lock_hold_ns,
                    field_decode_ns: performance.field_decode_ns,
                    record_bytes_read: performance.record_bytes_read,
                    bytes_checksummed: performance.bytes_checksummed,
                    fields_decoded: performance.fields_decoded,
                    point_read_batches: self
                        .point_reads
                        .inner
                        .metrics
                        .batches
                        .load(Ordering::Relaxed),
                    point_read_items: self.point_reads.inner.metrics.items.load(Ordering::Relaxed),
                    point_read_queue_ns: self
                        .point_reads
                        .inner
                        .metrics
                        .queue_ns
                        .load(Ordering::Relaxed),
                    point_read_execution_ns: self
                        .point_reads
                        .inner
                        .metrics
                        .execution_ns
                        .load(Ordering::Relaxed),
                    point_read_response_wait_ns: self
                        .point_reads
                        .inner
                        .metrics
                        .response_wait_ns
                        .load(Ordering::Relaxed),
                    point_read_largest_batch: self
                        .point_reads
                        .inner
                        .metrics
                        .largest_batch
                        .load(Ordering::Relaxed),
                    point_read_rejected: self
                        .point_reads
                        .inner
                        .metrics
                        .rejected
                        .load(Ordering::Relaxed),
                }),
            },
            &request_id,
        ))
    }

    async fn start_storage_maintenance(
        &self,
        request: Request<api::StartStorageMaintenanceRequest>,
    ) -> Result<Response<api::StorageMaintenanceOperation>, Status> {
        const MAX_RETAINED_OPERATIONS: usize = 4_096;
        authorize(&request, Role::Admin, "storage.maintenance.start")?;
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let kind = api::StorageMaintenanceKind::try_from(input.kind).map_err(|_| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::InvalidArgument,
                "storage maintenance kind is invalid",
                request_id.clone(),
                false,
            )
        })?;
        if kind == api::StorageMaintenanceKind::Unspecified || input.collection.is_empty() {
            return Err(typed_status(
                Code::InvalidArgument,
                api::ErrorCode::InvalidArgument,
                "storage maintenance collection and kind are required",
                request_id,
                false,
            ));
        }
        let collection = input.collection;
        let catalog_collection = collection.clone();
        self.catalog_call(&request_id, move |catalog| catalog.get(&catalog_collection))
            .await?;
        let operation_id = Uuid::new_v4().to_string();
        let operation = api::StorageMaintenanceOperation {
            operation_id: operation_id.clone(),
            collection: collection.clone(),
            kind: kind as i32,
            state: api::OperationState::Pending as i32,
            message: "accepted".to_owned(),
            input_generations: 0,
            output_generations: 0,
            input_bytes: 0,
            output_bytes: 0,
            bytes_reclaimed: 0,
            manifest_generation: 0,
            request_id: request_id.clone(),
        };
        {
            let mut operations = self.maintenance_operations.lock().map_err(|_| {
                typed_status(
                    Code::Internal,
                    api::ErrorCode::Internal,
                    "maintenance operation state unavailable",
                    request_id.clone(),
                    true,
                )
            })?;
            if operations.len() >= MAX_RETAINED_OPERATIONS {
                return Err(typed_status(
                    Code::ResourceExhausted,
                    api::ErrorCode::ResourceExhausted,
                    "maintenance operation history is full",
                    request_id,
                    true,
                ));
            }
            operations.insert(operation_id.clone(), operation.clone());
        }

        let state = self.clone();
        tokio::spawn(async move {
            let permit = match Arc::clone(&state.maintenance_permits).acquire_owned().await {
                Ok(permit) => permit,
                Err(_) => return,
            };
            let engine = Arc::clone(&state.document_engine);
            let target = collection.clone();
            let result = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                match kind {
                    api::StorageMaintenanceKind::Flush => {
                        engine.flush_collection(&target)?;
                        Ok(CompactionReport::default())
                    }
                    api::StorageMaintenanceKind::Compact
                    | api::StorageMaintenanceKind::RebuildSecondary => {
                        engine.compact_collection(&target)
                    }
                    api::StorageMaintenanceKind::Unspecified => {
                        Err(EngineError::Schema("storage maintenance kind"))
                    }
                }
            })
            .await;
            let Ok(mut operations) = state.maintenance_operations.lock() else {
                return;
            };
            let Some(operation) = operations.get_mut(&operation_id) else {
                return;
            };
            match result {
                Ok(Ok(report)) => {
                    operation.state = api::OperationState::Completed as i32;
                    operation.message = "completed".to_owned();
                    operation.input_generations = report.input_generations;
                    operation.output_generations = report.output_generations;
                    operation.input_bytes = report.input_bytes;
                    operation.output_bytes = report.output_bytes;
                    operation.bytes_reclaimed = report.bytes_reclaimed;
                    operation.manifest_generation = report.manifest_generation;
                }
                Ok(Err(error)) => {
                    operation.state = api::OperationState::Failed as i32;
                    operation.message = error.to_string();
                }
                Err(_) => {
                    operation.state = api::OperationState::Failed as i32;
                    operation.message = "maintenance worker failed".to_owned();
                }
            }
        });
        Ok(self.response(operation, &request_id))
    }

    async fn get_storage_maintenance(
        &self,
        request: Request<api::GetStorageMaintenanceRequest>,
    ) -> Result<Response<api::StorageMaintenanceOperation>, Status> {
        authorize(&request, Role::Admin, "storage.maintenance.get")?;
        let request_id = self.request_id(&request);
        let operation_id = request.into_inner().operation_id;
        let mut operation = self
            .maintenance_operations
            .lock()
            .map_err(|_| {
                typed_status(
                    Code::Internal,
                    api::ErrorCode::Internal,
                    "maintenance operation state unavailable",
                    request_id.clone(),
                    true,
                )
            })?
            .get(&operation_id)
            .cloned()
            .ok_or_else(|| {
                typed_status(
                    Code::NotFound,
                    api::ErrorCode::MaintenanceOperationNotFound,
                    "maintenance operation not found",
                    request_id.clone(),
                    false,
                )
            })?;
        operation.request_id.clone_from(&request_id);
        Ok(self.response(operation, &request_id))
    }
}

#[tonic::async_trait]
impl FunctionService for ServiceState {
    async fn register_function(
        &self,
        request: Request<api::RegisterFunctionRequest>,
    ) -> Result<Response<api::FunctionResponse>, Status> {
        authorize_admin_plane(&request)?;
        authorize(&request, Role::Admin, "function.register")?;
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let mut descriptor = function_descriptor(input.function).map_err(|reason| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::InvalidArgument,
                reason,
                request_id.clone(),
                false,
            )
        })?;
        descriptor.collection_id =
            validate_function_schema(&self.catalog, &descriptor).map_err(|reason| {
                typed_status(
                    Code::InvalidArgument,
                    api::ErrorCode::InvalidArgument,
                    reason,
                    request_id.clone(),
                    false,
                )
            })?;
        let module = input.wasm_module;
        let registered = self
            .function_call(&request_id, move |registry| {
                registry.register(descriptor, &module)
            })
            .await?;
        Ok(self.response(
            api::FunctionResponse {
                function: Some(api_function_descriptor(registered)),
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn get_function(
        &self,
        request: Request<api::GetFunctionRequest>,
    ) -> Result<Response<api::FunctionResponse>, Status> {
        authorize(&request, Role::Admin, "function.get")?;
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let descriptor = self
            .function_call(&request_id, move |registry| {
                registry.get(&input.name, &input.semantic_version)
            })
            .await?;
        Ok(self.response(
            api::FunctionResponse {
                function: Some(api_function_descriptor(descriptor)),
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn list_functions(
        &self,
        request: Request<api::ListFunctionsRequest>,
    ) -> Result<Response<api::ListFunctionsResponse>, Status> {
        authorize(&request, Role::Admin, "function.list")?;
        let request_id = self.request_id(&request);
        let limit = match request.get_ref().limit {
            0 => 100,
            value if value <= 1_000 => usize::try_from(value).unwrap_or(1_000),
            _ => {
                return Err(typed_status(
                    Code::InvalidArgument,
                    api::ErrorCode::InvalidArgument,
                    "function list limit is invalid",
                    request_id,
                    false,
                ));
            }
        };
        let mut functions = self
            .function_call(&request_id, FunctionRegistry::list)
            .await?;
        functions.truncate(limit);
        Ok(self.response(
            api::ListFunctionsResponse {
                functions: functions.into_iter().map(api_function_descriptor).collect(),
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn delete_function(
        &self,
        request: Request<api::DeleteFunctionRequest>,
    ) -> Result<Response<api::DeleteFunctionResponse>, Status> {
        authorize_admin_plane(&request)?;
        authorize(&request, Role::Admin, "function.delete")?;
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        self.function_call(&request_id, move |registry| {
            registry.delete(&input.name, &input.semantic_version)
        })
        .await?;
        Ok(self.response(
            api::DeleteFunctionResponse {
                deleted: true,
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }
}

#[tonic::async_trait]
impl DocumentService for ServiceState {
    type PutDocumentsStream =
        Pin<Box<dyn Stream<Item = Result<api::PutDocumentResult, Status>> + Send + 'static>>;
    type GetInt64FieldsStream =
        Pin<Box<dyn Stream<Item = Result<api::GetInt64FieldsResponse, Status>> + Send + 'static>>;

    async fn put_document(
        &self,
        request: Request<api::PutDocumentRequest>,
    ) -> Result<Response<api::DocumentResponse>, Status> {
        authorize(&request, Role::Writer, "document.put")?;
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let collection = input.collection;
        let document = document_input(input.document).map_err(|reason| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::SchemaViolation,
                reason,
                request_id.clone(),
                false,
            )
        })?;
        let expiration = expiration_input(input.expiration).map_err(|reason| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::InvalidExpiration,
                reason,
                request_id.clone(),
                false,
            )
        })?;
        let routing_key = if self.cluster.is_some() {
            let routing_collection = collection.clone();
            let routing_document = document.clone();
            Some(
                self.engine_call(&request_id, move |engine| match &routing_document {
                    EngineDocumentInput::Json(document) => {
                        engine.primary_key_from_json(&routing_collection, document)
                    }
                    EngineDocumentInput::Typed(fields) => {
                        engine.primary_key_from_typed(&routing_collection, fields)
                    }
                })
                .await?,
            )
        } else {
            None
        };
        let stored = if let Some(routing_key) = routing_key {
            self.keyed_engine_call(&routing_key, &request_id, move |engine| match document {
                EngineDocumentInput::Json(document) => {
                    engine.put_json(&collection, &document, expiration)
                }
                EngineDocumentInput::Typed(fields) => {
                    engine.put_typed(&collection, &fields, expiration)
                }
            })
            .await?
        } else {
            self.engine_call(&request_id, move |engine| match document {
                EngineDocumentInput::Json(document) => {
                    engine.put_json(&collection, &document, expiration)
                }
                EngineDocumentInput::Typed(fields) => {
                    engine.put_typed(&collection, &fields, expiration)
                }
            })
            .await?
        };
        info!(
            request_id,
            collection = stored.collection,
            operation = "put_document",
            commit_sequence = stored.metadata.commit_sequence,
            "request_completed"
        );
        let response = api_document(
            stored,
            request_id.clone(),
            api::DocumentResponseFormat::Json,
            true,
        )
        .map_err(|error| engine_status(error, &request_id))?;
        Ok(self.response(response, &request_id))
    }

    async fn put_documents(
        &self,
        request: Request<tonic::Streaming<api::PutDocumentItem>>,
    ) -> Result<Response<Self::PutDocumentsStream>, Status> {
        authorize(&request, Role::Writer, "document.put_stream")?;
        let request_id = self.request_id(&request);
        let mut input = request.into_inner();
        let state = self.clone();
        let output_request_id = request_id.clone();
        let output = async_stream::stream! {
            let mut item_ids = HashSet::new();
            let mut item_id_order = VecDeque::new();
            let mut item_count = 0_usize;
            let mut input_bytes = 0_usize;
            loop {
                let item = match input.message().await {
                    Ok(Some(item)) => item,
                    Ok(None) => break,
                    Err(error) => {
                        yield Err(error);
                        break;
                    }
                };
                item_count = item_count.saturating_add(1);
                input_bytes = input_bytes.saturating_add(item.encoded_len());
                if item_count > state.max_bulk_items || input_bytes > state.max_bulk_bytes {
                    yield Err(typed_status(
                        Code::ResourceExhausted,
                        api::ErrorCode::ResourceExhausted,
                        "bulk stream quota exceeded",
                        output_request_id.clone(),
                        false,
                    ));
                    break;
                }
                let item_id = item.item_id;
                if !valid_correlation_id(&item_id) || !item_ids.insert(item_id.clone()) {
                    yield Ok(api::PutDocumentResult {
                        item_id,
                        document: None,
                        error: Some(api_error_detail(
                            api::ErrorCode::DuplicateItemId,
                            "bulk item ID is invalid or duplicated",
                            &output_request_id,
                            false,
                        )),
                    });
                    continue;
                }
                item_id_order.push_back(item_id.clone());
                if item_id_order.len() > 4_096
                    && let Some(expired) = item_id_order.pop_front()
                {
                    item_ids.remove(&expired);
                }
                let document = match document_input(item.document) {
                    Ok(document) => document,
                    Err(reason) => {
                        yield Ok(api::PutDocumentResult {
                            item_id,
                            document: None,
                            error: Some(api_error_detail(
                                api::ErrorCode::SchemaViolation,
                                reason,
                                &output_request_id,
                                false,
                            )),
                        });
                        continue;
                    }
                };
                let expiration = match expiration_input(item.expiration) {
                    Ok(expiration) => expiration,
                    Err(reason) => {
                        yield Ok(api::PutDocumentResult {
                            item_id,
                            document: None,
                            error: Some(api_error_detail(
                                api::ErrorCode::InvalidExpiration,
                                reason,
                                &output_request_id,
                                false,
                            )),
                        });
                        continue;
                    }
                };
                let collection = item.collection;
                let engine = Arc::clone(&state.document_engine);
                let result = tokio::task::spawn_blocking(move || {
                    match document {
                        EngineDocumentInput::Json(document) => {
                            engine.put_json(&collection, &document, expiration)
                        }
                        EngineDocumentInput::Typed(fields) => {
                            engine.put_typed(&collection, &fields, expiration)
                        }
                    }
                })
                .await;
                match result {
                    Ok(Ok(document)) => match api_document(
                        document,
                        output_request_id.clone(),
                        api::DocumentResponseFormat::Json,
                        true,
                    ) {
                        Ok(document) => yield Ok(api::PutDocumentResult {
                            item_id,
                            document: Some(document),
                            error: None,
                        }),
                        Err(error) => yield Ok(api::PutDocumentResult {
                            item_id,
                            document: None,
                            error: Some(engine_error_detail(error, &output_request_id)),
                        }),
                    },
                    Ok(Err(error)) => yield Ok(api::PutDocumentResult {
                        item_id,
                        document: None,
                        error: Some(engine_error_detail(error, &output_request_id)),
                    }),
                    Err(_) => yield Err(typed_status(
                        Code::Internal,
                        api::ErrorCode::Internal,
                        "bulk document worker failed",
                        output_request_id.clone(),
                        false,
                    )),
                }
            }
            info!(
                request_id = output_request_id,
                operation = "put_documents",
                item_count,
                input_bytes,
                "stream_completed"
            );
        };
        Ok(self.response(Box::pin(output), &request_id))
    }

    async fn get_document(
        &self,
        request: Request<api::GetDocumentRequest>,
    ) -> Result<Response<api::DocumentResponse>, Status> {
        authorize(&request, Role::Reader, "document.get")?;
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let format = response_format(input.response_format).map_err(|reason| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::InvalidArgument,
                reason,
                request_id.clone(),
                false,
            )
        })?;
        let include_metadata = input.include_metadata;
        let collection = input.collection;
        let key = primary_key(input.key).map_err(|reason| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::InvalidArgument,
                reason,
                request_id.clone(),
                false,
            )
        })?;
        let fields = input.fields;
        let routing_key = key.clone();
        let document = self
            .keyed_engine_call(&routing_key, &request_id, move |engine| {
                engine.get(&collection, &key, &fields)
            })
            .await?;
        let response = api_document(document, request_id.clone(), format, include_metadata)
            .map_err(|error| engine_status(error, &request_id))?;
        Ok(self.response(response, &request_id))
    }

    async fn get_int64_field(
        &self,
        request: Request<api::GetInt64FieldRequest>,
    ) -> Result<Response<api::GetInt64FieldResponse>, Status> {
        authorize(&request, Role::Reader, "document.get")?;
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let field_id = u16::try_from(input.field_id).map_err(|_| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::InvalidArgument,
                "field ID is invalid",
                request_id.clone(),
                false,
            )
        })?;
        let key = input.key;
        let routing_key = PrimaryKey::Int64(key);
        let collection = input.collection;
        let value = self
            .keyed_engine_call(&routing_key, &request_id, move |engine| {
                engine.get_int64_field(&collection, key, field_id)
            })
            .await?;
        Ok(self.response(
            api::GetInt64FieldResponse {
                key,
                value: Some(api_field_value(value)),
            },
            &request_id,
        ))
    }

    async fn get_int64_fields(
        &self,
        request: Request<tonic::Streaming<api::GetInt64FieldsRequest>>,
    ) -> Result<Response<Self::GetInt64FieldsStream>, Status> {
        authorize(&request, Role::Reader, "document.get_stream")?;
        let request_id = self.request_id(&request);
        let mut input = request.into_inner();
        let state = self.clone();
        let capacity = self.point_read_stream_capacity;
        let (output_tx, mut output_rx) = mpsc::channel(capacity);
        let permits = Arc::new(Semaphore::new(capacity));
        let input_request_id: Arc<str> = Arc::from(request_id.clone());
        tokio::spawn(async move {
            let open = match input.message().await {
                Ok(Some(api::GetInt64FieldsRequest {
                    item: Some(api::get_int64_fields_request::Item::Open(open)),
                })) => open,
                Ok(Some(_)) => {
                    let _ = output_tx
                        .send(PointReadOutput {
                            item: Err(typed_status(
                                Code::InvalidArgument,
                                api::ErrorCode::InvalidArgument,
                                "integer field stream must begin with an open message",
                                input_request_id.to_string(),
                                false,
                            )),
                            _permit: None,
                        })
                        .await;
                    return;
                }
                Ok(None) => {
                    let _ = output_tx
                        .send(PointReadOutput {
                            item: Err(typed_status(
                                Code::InvalidArgument,
                                api::ErrorCode::InvalidArgument,
                                "integer field stream is empty",
                                input_request_id.to_string(),
                                false,
                            )),
                            _permit: None,
                        })
                        .await;
                    return;
                }
                Err(error) => {
                    let _ = output_tx
                        .send(PointReadOutput {
                            item: Err(error),
                            _permit: None,
                        })
                        .await;
                    return;
                }
            };
            if open.collection.is_empty() {
                let _ = output_tx
                    .send(PointReadOutput {
                        item: Err(typed_status(
                            Code::InvalidArgument,
                            api::ErrorCode::InvalidArgument,
                            "integer field stream collection is required",
                            input_request_id.to_string(),
                            false,
                        )),
                        _permit: None,
                    })
                    .await;
                return;
            }
            let field_id = match u16::try_from(open.field_id) {
                Ok(field_id) => field_id,
                Err(_) => {
                    let _ = output_tx
                        .send(PointReadOutput {
                            item: Err(typed_status(
                                Code::InvalidArgument,
                                api::ErrorCode::InvalidArgument,
                                "field ID is invalid",
                                input_request_id.to_string(),
                                false,
                            )),
                            _permit: None,
                        })
                        .await;
                    return;
                }
            };
            let collection: Arc<str> = Arc::from(open.collection);
            let mut item_count = 0_u64;
            loop {
                let lookup = match input.message().await {
                    Ok(Some(api::GetInt64FieldsRequest {
                        item: Some(api::get_int64_fields_request::Item::Lookup(lookup)),
                    })) => lookup,
                    Ok(Some(_)) => {
                        let _ = output_tx
                            .send(PointReadOutput {
                                item: Err(typed_status(
                                    Code::InvalidArgument,
                                    api::ErrorCode::InvalidArgument,
                                    "integer field stream accepts exactly one open message",
                                    input_request_id.to_string(),
                                    false,
                                )),
                                _permit: None,
                            })
                            .await;
                        break;
                    }
                    Ok(None) => break,
                    Err(error) => {
                        let _ = output_tx
                            .send(PointReadOutput {
                                item: Err(error),
                                _permit: None,
                            })
                            .await;
                        break;
                    }
                };
                let permit = match Arc::clone(&permits).acquire_owned().await {
                    Ok(permit) => permit,
                    Err(_) => break,
                };
                item_count = item_count.saturating_add(1);
                let sequence = lookup.sequence;
                let key = lookup.key;
                let routing_key = PrimaryKey::Int64(key);
                let engine = match state.engine_for_key(&routing_key, &input_request_id) {
                    Ok(engine) => engine,
                    Err(status) => {
                        let _ = output_tx
                            .send(PointReadOutput {
                                item: Err(status),
                                _permit: Some(permit),
                            })
                            .await;
                        break;
                    }
                };
                let job = PointReadJob {
                    engine,
                    collection: Arc::clone(&collection),
                    field_id,
                    sequence,
                    key,
                    enqueued: StdInstant::now(),
                    request_id: Arc::clone(&input_request_id),
                    output: output_tx.clone(),
                    permit,
                };
                if let Err(job) = state.point_reads.submit(job) {
                    let error = api_error_detail(
                        api::ErrorCode::ResourceExhausted,
                        "point-read dispatcher is at capacity",
                        &input_request_id,
                        true,
                    );
                    let _ = job
                        .output
                        .send(PointReadOutput {
                            item: Ok(api::GetInt64FieldsResponse {
                                sequence: job.sequence,
                                key: job.key,
                                value: None,
                                error: Some(error),
                            }),
                            _permit: Some(job.permit),
                        })
                        .await;
                }
            }
            info!(
                request_id = input_request_id.as_ref(),
                operation = "get_int64_fields",
                item_count,
                "stream_completed"
            );
        });
        let output = async_stream::stream! {
            while let Some(output) = output_rx.recv().await {
                let PointReadOutput { item, _permit } = output;
                yield item;
                drop(_permit);
            }
        };
        Ok(self.response(Box::pin(output), &request_id))
    }

    async fn batch_get_documents(
        &self,
        request: Request<api::BatchGetDocumentsRequest>,
    ) -> Result<Response<api::BatchGetDocumentsResponse>, Status> {
        authorize(&request, Role::Reader, "document.batch_get")?;
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let format = response_format(input.response_format).map_err(|reason| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::InvalidArgument,
                reason,
                request_id.clone(),
                false,
            )
        })?;
        let include_metadata = input.include_metadata;
        if input.items.is_empty() || input.items.len() > srotara_engine::MAX_BATCH_ITEMS {
            return Err(typed_status(
                Code::InvalidArgument,
                api::ErrorCode::InvalidBatch,
                "batch item count is invalid",
                request_id,
                false,
            ));
        }
        let mut ids = HashSet::with_capacity(input.items.len());
        let mut item_ids = Vec::with_capacity(input.items.len());
        let mut keys = Vec::with_capacity(input.items.len());
        for item in input.items {
            if !valid_correlation_id(&item.item_id) || !ids.insert(item.item_id.clone()) {
                return Err(typed_status(
                    Code::InvalidArgument,
                    api::ErrorCode::InvalidBatch,
                    "batch item IDs must be unique and bounded",
                    request_id,
                    false,
                ));
            }
            item_ids.push(item.item_id);
            keys.push(primary_key(item.key).map_err(|reason| {
                typed_status(
                    Code::InvalidArgument,
                    api::ErrorCode::InvalidArgument,
                    reason,
                    request_id.clone(),
                    false,
                )
            })?);
        }
        let collection = input.collection;
        let fields = input.fields;
        let results = self
            .engine_call(&request_id, move |engine| {
                engine.batch_get(&collection, &keys, &fields)
            })
            .await?;
        let results = item_ids
            .into_iter()
            .zip(results)
            .map(|(item_id, result)| match result {
                Ok(document) => {
                    match api_document(document, String::new(), format, include_metadata) {
                        Ok(document) => api::BatchGetDocumentResult {
                            item_id,
                            document: Some(document),
                            error: None,
                        },
                        Err(error) => api::BatchGetDocumentResult {
                            item_id,
                            document: None,
                            error: Some(engine_error_detail(error, &request_id)),
                        },
                    }
                }
                Err(error) => api::BatchGetDocumentResult {
                    item_id,
                    document: None,
                    error: Some(engine_error_detail(error, &request_id)),
                },
            })
            .collect();
        Ok(self.response(
            api::BatchGetDocumentsResponse {
                results,
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }

    async fn delete_document(
        &self,
        request: Request<api::DeleteDocumentRequest>,
    ) -> Result<Response<api::DeleteDocumentResponse>, Status> {
        authorize(&request, Role::Writer, "document.delete")?;
        let request_id = self.request_id(&request);
        let input = request.into_inner();
        let collection = input.collection;
        let key = primary_key(input.key).map_err(|reason| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::InvalidArgument,
                reason,
                request_id.clone(),
                false,
            )
        })?;
        let routing_key = key.clone();
        let result = self
            .keyed_engine_call(&routing_key, &request_id, move |engine| {
                engine.delete(&collection, &key)
            })
            .await?;
        Ok(self.response(
            api::DeleteDocumentResponse {
                deleted: result.is_some(),
                metadata: result.map(api_document_metadata),
                request_id: request_id.clone(),
            },
            &request_id,
        ))
    }
}

#[tonic::async_trait]
impl QueryService for ServiceState {
    type ExecuteQueryBatchStream =
        Pin<Box<dyn Stream<Item = Result<api::QueryBatchResponse, Status>> + Send + 'static>>;

    #[allow(deprecated)]
    async fn execute_query(
        &self,
        request: Request<api::ExecuteQueryRequest>,
    ) -> Result<Response<api::QueryResponse>, Status> {
        authorize(&request, Role::Reader, "query.execute")?;
        let request_id = self.request_id(&request);
        let authorization = request.metadata().get("authorization").cloned();
        let input = request.into_inner();
        if self.cluster.is_some() {
            let response = self
                .execute_distributed_query(input, &request_id, authorization)
                .await?;
            return Ok(self.response(response, &request_id));
        }
        let prepared = prepare_query(input).map_err(|reason| {
            typed_status(
                Code::InvalidArgument,
                api::ErrorCode::InvalidArgument,
                reason,
                request_id.clone(),
                false,
            )
        })?;
        let include_explain = prepared.include_explain;
        let format = prepared.response_format;
        let cancellation = Arc::new(AtomicBool::new(false));
        let _cancellation_guard = CancellationGuard(Arc::clone(&cancellation));
        let registry = Arc::clone(&self.function_registry);
        let catalog = Arc::clone(&self.catalog);
        let result = self
            .engine_call(&request_id, move |engine| {
                execute_prepared_query(engine, &registry, &catalog, prepared, cancellation)
            })
            .await?;
        let response = query_response_with_format(result, include_explain, &request_id, format)
            .map_err(|error| engine_status(error, &request_id))?;
        Ok(self.response(response, &request_id))
    }

    #[allow(deprecated)]
    async fn execute_query_batch(
        &self,
        request: Request<api::ExecuteQueryBatchRequest>,
    ) -> Result<Response<Self::ExecuteQueryBatchStream>, Status> {
        authorize(&request, Role::Reader, "query.execute_batch")?;
        let request_id = self.request_id(&request);
        let authorization = request.metadata().get("authorization").cloned();
        let request = request.into_inner();
        validate_batch_request(&request, &self.query_config, &request_id)?;
        let parallelism = if request.max_parallelism == 0 {
            self.query_config.max_batch_parallelism
        } else {
            usize::try_from(request.max_parallelism).unwrap_or(usize::MAX)
        };
        self.query_batches_total.fetch_add(1, Ordering::Relaxed);
        self.batch_queries_total.fetch_add(
            u64::try_from(request.queries.len()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        let (sender, receiver) = mpsc::channel::<Result<api::QueryBatchResponse, Status>>(
            self.query_config.response_channel_capacity,
        );
        if self.cluster.is_some() {
            let state = self.clone();
            let batch_id = request.batch_id;
            let items = request.queries;
            let output_request_id = request_id.clone();
            let chunk_documents = self.query_config.response_chunk_documents;
            let default_timeout_ms = self.query_config.default_item_timeout_ms;
            tokio::spawn(async move {
                stream::iter(items)
                    .for_each_concurrent(parallelism, |item| {
                        let state = state.clone();
                        let sender = sender.clone();
                        let batch_id = batch_id.clone();
                        let request_id = output_request_id.clone();
                        let authorization = authorization.clone();
                        async move {
                            let fingerprint = Sha256::digest(
                                item.query
                                    .as_ref()
                                    .map_or_else(Vec::new, Message::encode_to_vec),
                            )
                            .to_vec();
                            let timeout_ms = if item.timeout_ms == 0 {
                                default_timeout_ms
                            } else {
                                item.timeout_ms
                            };
                            let deadline = Instant::now() + Duration::from_millis(timeout_ms);
                            let permit = timeout_at(
                                deadline,
                                Arc::clone(&state.batch_permits).acquire_owned(),
                            )
                            .await;
                            let result = match (permit, item.query) {
                                (Ok(Ok(permit)), Some(query)) => {
                                    state
                                        .batch_queries_in_flight
                                        .fetch_add(1, Ordering::Relaxed);
                                    let guard =
                                        InFlightGuard(Arc::clone(&state.batch_queries_in_flight));
                                    let result = timeout_at(
                                        deadline,
                                        state.execute_distributed_query(
                                            query,
                                            &item.query_id,
                                            authorization,
                                        ),
                                    )
                                    .await;
                                    drop(permit);
                                    drop(guard);
                                    match result {
                                        Ok(result) => result,
                                        Err(_) => Err(typed_status(
                                            Code::DeadlineExceeded,
                                            api::ErrorCode::DeadlineExceeded,
                                            "query item deadline exceeded",
                                            item.query_id.clone(),
                                            true,
                                        )),
                                    }
                                }
                                (Ok(Ok(_)), None) => Err(typed_status(
                                    Code::InvalidArgument,
                                    api::ErrorCode::InvalidArgument,
                                    "query request is required",
                                    item.query_id.clone(),
                                    false,
                                )),
                                (Ok(Err(_)), _) => Err(typed_status(
                                    Code::Internal,
                                    api::ErrorCode::Internal,
                                    "query scheduler is unavailable",
                                    item.query_id.clone(),
                                    true,
                                )),
                                (Err(_), _) => Err(typed_status(
                                    Code::DeadlineExceeded,
                                    api::ErrorCode::DeadlineExceeded,
                                    "query item deadline exceeded",
                                    item.query_id.clone(),
                                    true,
                                )),
                            };
                            if result.is_err() {
                                state
                                    .batch_query_failures_total
                                    .fetch_add(1, Ordering::Relaxed);
                            }
                            let _ = send_distributed_batch_result(
                                &sender,
                                &batch_id,
                                &request_id,
                                chunk_documents,
                                item.query_id,
                                item.deduplication_key,
                                fingerprint,
                                result,
                            )
                            .await;
                        }
                    })
                    .await;
            });
            return Ok(self.response(
                Box::pin(ReceiverStream::new(receiver)) as Self::ExecuteQueryBatchStream,
                &request_id,
            ));
        }
        let scheduler = BatchScheduler {
            batch_id: request.batch_id,
            request_id: request_id.clone(),
            pending: request.queries.into(),
            parallelism,
            chunk_documents: self.query_config.response_chunk_documents,
            default_timeout_ms: self.query_config.default_item_timeout_ms,
            engine: Arc::clone(&self.document_engine),
            registry: Arc::clone(&self.function_registry),
            catalog: Arc::clone(&self.catalog),
            global_permits: Arc::clone(&self.batch_permits),
            failures: Arc::clone(&self.batch_query_failures_total),
            in_flight: Arc::clone(&self.batch_queries_in_flight),
            sender,
        };
        tokio::spawn(scheduler.run());
        Ok(self.response(
            Box::pin(ReceiverStream::new(receiver)) as Self::ExecuteQueryBatchStream,
            &request_id,
        ))
    }
}

#[derive(Debug)]
struct PreparedQuery {
    collection: String,
    expression: Expression,
    projection: Vec<String>,
    limit: usize,
    include_explain: bool,
    response_format: api::DocumentResponseFormat,
    cursor: Option<String>,
    custom_predicate: Option<api::CustomPredicateInvocation>,
}

#[allow(deprecated)]
fn prepare_query(request: api::ExecuteQueryRequest) -> Result<PreparedQuery, &'static str> {
    if !request.query.is_empty() {
        return Err("legacy opaque query bytes are unsupported");
    }
    let format = response_format(request.response_format)?;
    Ok(PreparedQuery {
        collection: request.collection,
        expression: query_expression(request.expression)?,
        projection: request.fields,
        limit: if request.limit == 0 {
            100
        } else {
            usize::try_from(request.limit).unwrap_or(usize::MAX)
        },
        include_explain: request.explain,
        response_format: format,
        cursor: (!request.cursor.is_empty()).then_some(request.cursor),
        custom_predicate: request.custom_predicate,
    })
}

fn execute_prepared_query(
    engine: &DocumentEngine,
    registry: &FunctionRegistry,
    catalog: &Catalog,
    query: PreparedQuery,
    cancellation: Arc<AtomicBool>,
) -> Result<QueryResult, EngineError> {
    execute_prepared_query_after(engine, registry, catalog, query, cancellation, 0)
}

fn execute_prepared_query_after(
    engine: &DocumentEngine,
    registry: &FunctionRegistry,
    catalog: &Catalog,
    query: PreparedQuery,
    cancellation: Arc<AtomicBool>,
    after_document_id: u64,
) -> Result<QueryResult, EngineError> {
    let predicate = query
        .custom_predicate
        .map(|invocation| {
            prepare_pinned_predicate(
                registry,
                catalog,
                &query.collection,
                invocation,
                cancellation,
            )
        })
        .transpose()?;
    if after_document_id != 0 {
        engine.query_page_after_document_id(
            &query.collection,
            &query.expression,
            &query.projection,
            query.limit,
            after_document_id,
            predicate.as_ref().map(|value| value as &dyn RowPredicate),
        )
    } else if let Some(predicate) = predicate.as_ref() {
        engine.query_page_with_predicate_and_timing(
            &query.collection,
            &query.expression,
            &query.projection,
            query.limit,
            query.cursor.as_deref(),
            predicate,
            query.include_explain,
        )
    } else {
        engine.query_page_with_timing(
            &query.collection,
            &query.expression,
            &query.projection,
            query.limit,
            query.cursor.as_deref(),
            query.include_explain,
        )
    }
}

#[derive(Debug)]
struct CancellationGuard(Arc<AtomicBool>);

impl Drop for CancellationGuard {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

#[derive(Debug)]
struct ResolvedFunctionField {
    schema_field_id: u16,
    abi_field_id: u32,
    value_type: AbiValueType,
    cardinality: AbiCardinality,
}

#[derive(Debug)]
struct OwnedFunctionArgument {
    id: u32,
    value_type: AbiValueType,
    cardinality: AbiCardinality,
    value: Option<Vec<u8>>,
}

#[derive(Debug)]
struct PinnedRowPredicate {
    predicate: Arc<RegisteredPredicate>,
    fields: Vec<ResolvedFunctionField>,
    arguments: Vec<OwnedFunctionArgument>,
    fingerprint: [u8; 32],
    cancellation: Arc<AtomicBool>,
}

impl RowPredicate for PinnedRowPredicate {
    fn fingerprint(&self) -> [u8; 32] {
        self.fingerprint
    }

    fn maximum_candidates(&self) -> usize {
        self.predicate.limits().candidate_count
    }

    fn evaluate(&self, record: RecordView<'_>) -> Result<bool, FunctionError> {
        let mut fields = Vec::with_capacity(self.fields.len());
        for declared in &self.fields {
            let field = record
                .field(declared.schema_field_id)
                .map_err(|_| FunctionError::ExecutionFailed)?
                .ok_or(FunctionError::InvalidInput)?;
            if abi_value_type(field.value_type) != declared.value_type
                || abi_cardinality(field.cardinality) != declared.cardinality
            {
                return Err(FunctionError::InvalidInput);
            }
            fields.push(AbiEntry {
                id: declared.abi_field_id,
                value_type: declared.value_type,
                cardinality: declared.cardinality,
                value: (!field.is_null).then(|| field.encoded()),
            });
        }
        let arguments = self
            .arguments
            .iter()
            .map(|argument| AbiEntry {
                id: argument.id,
                value_type: argument.value_type,
                cardinality: argument.cardinality,
                value: argument.value.as_deref(),
            })
            .collect::<Vec<_>>();
        let frame = encode_input_frame(&fields, &arguments, self.predicate.limits().input_bytes)?;
        self.predicate
            .execute_cancelable(&frame, Arc::clone(&self.cancellation))
    }
}

fn prepare_pinned_predicate(
    registry: &FunctionRegistry,
    catalog: &Catalog,
    collection: &str,
    invocation: api::CustomPredicateInvocation,
    cancellation: Arc<AtomicBool>,
) -> Result<PinnedRowPredicate, EngineError> {
    let descriptor = registry
        .get(&invocation.name, &invocation.version)
        .map_err(registry_query_error)?;
    let predicate = registry
        .predicate(&invocation.name, &invocation.version)
        .map_err(registry_query_error)?;
    let collection = catalog.get(collection)?;
    if descriptor.collection != collection.name
        || descriptor.collection_id != *collection.collection_id.as_bytes()
    {
        return Err(EngineError::Function(FunctionError::InvalidInput));
    }
    let mut fields = Vec::with_capacity(descriptor.fields.len());
    for declared in &descriptor.fields {
        let schema = collection
            .schema
            .fields
            .iter()
            .find(|field| field.name == declared.name)
            .ok_or(EngineError::Function(FunctionError::InvalidInput))?;
        if catalog_abi_type(schema.value_type) != declared.value_type
            || catalog_abi_cardinality(schema.cardinality) != declared.cardinality
            || declared.decimal_scale.map(|value| value as u16) != schema.scale
                && declared.value_type == AbiValueType::Decimal
        {
            return Err(EngineError::Function(FunctionError::InvalidInput));
        }
        fields.push(ResolvedFunctionField {
            schema_field_id: schema.field_id,
            abi_field_id: u32::from(schema.field_id),
            value_type: declared.value_type,
            cardinality: declared.cardinality,
        });
    }
    fields.sort_unstable_by_key(|field| field.abi_field_id);

    let mut supplied = HashMap::new();
    for argument in invocation.arguments {
        if argument.name.is_empty() || supplied.insert(argument.name, argument.value).is_some() {
            return Err(EngineError::Function(FunctionError::InvalidInput));
        }
    }
    if supplied.len() != descriptor.arguments.len() {
        return Err(EngineError::Function(FunctionError::InvalidInput));
    }
    let mut arguments = Vec::with_capacity(descriptor.arguments.len());
    for (position, declared) in descriptor.arguments.iter().enumerate() {
        let value = supplied
            .remove(&declared.name)
            .ok_or(EngineError::Function(FunctionError::InvalidInput))?;
        arguments.push(OwnedFunctionArgument {
            id: u32::try_from(position + 1)
                .map_err(|_| EngineError::Function(FunctionError::InvalidInput))?,
            value_type: declared.value_type,
            cardinality: declared.cardinality,
            value: encode_function_argument(value, declared)?,
        });
    }
    let mut digest = Sha256::new();
    digest.update(b"srotara-function-invocation-v1");
    digest.update(descriptor.digest);
    digest.update(descriptor.name.as_bytes());
    digest.update(descriptor.version.as_bytes());
    for argument in &arguments {
        digest.update(argument.id.to_le_bytes());
        digest.update([argument.value_type as u8, argument.cardinality as u8]);
        if let Some(value) = &argument.value {
            digest.update(u64::try_from(value.len()).unwrap_or(u64::MAX).to_le_bytes());
            digest.update(value);
        } else {
            digest.update(u64::MAX.to_le_bytes());
        }
    }
    Ok(PinnedRowPredicate {
        predicate,
        fields,
        arguments,
        fingerprint: digest.finalize().into(),
        cancellation,
    })
}

fn registry_query_error(error: RegistryError) -> EngineError {
    EngineError::Function(match error {
        RegistryError::ResourceLimit | RegistryError::Function(FunctionError::ResourceLimit) => {
            FunctionError::ResourceLimit
        }
        RegistryError::Function(error) => error,
        RegistryError::NotFound | RegistryError::Invalid | RegistryError::AlreadyExists => {
            FunctionError::InvalidInput
        }
        RegistryError::Storage(_) | RegistryError::Io(_) => FunctionError::ExecutionFailed,
    })
}

fn abi_value_type(value: RecordValueType) -> AbiValueType {
    match value {
        RecordValueType::String => AbiValueType::String,
        RecordValueType::Int64 => AbiValueType::Int64,
        RecordValueType::Float64 => AbiValueType::Float64,
        RecordValueType::Decimal => AbiValueType::Decimal,
        RecordValueType::Date => AbiValueType::Date,
        RecordValueType::Timestamp => AbiValueType::Timestamp,
        RecordValueType::Boolean => AbiValueType::Boolean,
        RecordValueType::Bytes => AbiValueType::Bytes,
    }
}

fn abi_cardinality(value: RecordCardinality) -> AbiCardinality {
    match value {
        RecordCardinality::Scalar => AbiCardinality::Scalar,
        RecordCardinality::Array => AbiCardinality::Array,
    }
}

fn catalog_abi_type(value: catalog::ValueType) -> AbiValueType {
    match value {
        catalog::ValueType::String => AbiValueType::String,
        catalog::ValueType::Int64 => AbiValueType::Int64,
        catalog::ValueType::Float64 => AbiValueType::Float64,
        catalog::ValueType::Decimal => AbiValueType::Decimal,
        catalog::ValueType::Date => AbiValueType::Date,
        catalog::ValueType::Timestamp => AbiValueType::Timestamp,
        catalog::ValueType::Boolean => AbiValueType::Boolean,
        catalog::ValueType::Bytes => AbiValueType::Bytes,
    }
}

fn catalog_abi_cardinality(value: catalog::Cardinality) -> AbiCardinality {
    match value {
        catalog::Cardinality::Scalar => AbiCardinality::Scalar,
        catalog::Cardinality::Array => AbiCardinality::Array,
    }
}

fn encode_function_argument(
    value: Option<api::FieldValue>,
    declared: &FunctionField,
) -> Result<Option<Vec<u8>>, EngineError> {
    let kind = value
        .and_then(|value| value.kind)
        .ok_or(EngineError::Function(FunctionError::InvalidInput))?;
    if let api::field_value::Kind::NullValue(null) = kind {
        if !declared.nullable || api::NullValue::try_from(null).ok() != Some(api::NullValue::Null) {
            return Err(EngineError::Function(FunctionError::InvalidInput));
        }
        return Ok(None);
    }
    let bytes = match (declared.value_type, declared.cardinality, kind) {
        (
            AbiValueType::String,
            AbiCardinality::Scalar,
            api::field_value::Kind::StringValue(value),
        ) => value.into_bytes(),
        (
            AbiValueType::Int64,
            AbiCardinality::Scalar,
            api::field_value::Kind::Int64Value(value),
        )
        | (
            AbiValueType::Timestamp,
            AbiCardinality::Scalar,
            api::field_value::Kind::Int64Value(value),
        ) => value.to_le_bytes().to_vec(),
        (
            AbiValueType::Float64,
            AbiCardinality::Scalar,
            api::field_value::Kind::Float64Value(value),
        ) => canonical_float_bits(value).to_le_bytes().to_vec(),
        (
            AbiValueType::Decimal,
            AbiCardinality::Scalar,
            api::field_value::Kind::DecimalValue(value),
        ) => parse_scaled_decimal(
            &value,
            declared
                .decimal_scale
                .ok_or(EngineError::Function(FunctionError::InvalidInput))?,
        )?
        .to_le_bytes()
        .to_vec(),
        (AbiValueType::Date, AbiCardinality::Scalar, api::field_value::Kind::DateValue(value)) => {
            parse_abi_date(&value)?.to_le_bytes().to_vec()
        }
        (
            AbiValueType::Timestamp,
            AbiCardinality::Scalar,
            api::field_value::Kind::TimestampValue(value),
        ) => parse_abi_timestamp(&value)?.to_le_bytes().to_vec(),
        (
            AbiValueType::Boolean,
            AbiCardinality::Scalar,
            api::field_value::Kind::BooleanValue(value),
        ) => vec![u8::from(value)],
        (
            AbiValueType::Bytes,
            AbiCardinality::Scalar,
            api::field_value::Kind::BytesValue(value),
        ) => value,
        (
            AbiValueType::String,
            AbiCardinality::Array,
            api::field_value::Kind::StringArray(values),
        ) => encode_variable_array(values.values.iter().map(String::as_bytes))?,
        (
            AbiValueType::Bytes,
            AbiCardinality::Array,
            api::field_value::Kind::BytesArray(values),
        ) => encode_variable_array(values.values.iter().map(Vec::as_slice))?,
        (
            AbiValueType::Int64,
            AbiCardinality::Array,
            api::field_value::Kind::Int64Array(values),
        ) => encode_fixed_array(
            values
                .values
                .iter()
                .map(|value| value.to_le_bytes().to_vec()),
        )?,
        (
            AbiValueType::Float64,
            AbiCardinality::Array,
            api::field_value::Kind::Float64Array(values),
        ) => encode_fixed_array(
            values
                .values
                .iter()
                .map(|value| canonical_float_bits(*value).to_le_bytes().to_vec()),
        )?,
        (
            AbiValueType::Decimal,
            AbiCardinality::Array,
            api::field_value::Kind::DecimalArray(values),
        ) => {
            let scale = declared
                .decimal_scale
                .ok_or(EngineError::Function(FunctionError::InvalidInput))?;
            encode_fixed_array(
                values
                    .values
                    .iter()
                    .map(|value| {
                        parse_scaled_decimal(value, scale).map(|value| value.to_le_bytes().to_vec())
                    })
                    .collect::<Result<Vec<_>, _>>()?
                    .into_iter(),
            )?
        }
        (AbiValueType::Date, AbiCardinality::Array, api::field_value::Kind::DateArray(values)) => {
            encode_fixed_array(
                values
                    .values
                    .iter()
                    .map(|value| parse_abi_date(value).map(|value| value.to_le_bytes().to_vec()))
                    .collect::<Result<Vec<_>, _>>()?
                    .into_iter(),
            )?
        }
        (
            AbiValueType::Timestamp,
            AbiCardinality::Array,
            api::field_value::Kind::TimestampArray(values),
        ) => encode_fixed_array(
            values
                .values
                .iter()
                .map(|value| parse_abi_timestamp(value).map(|value| value.to_le_bytes().to_vec()))
                .collect::<Result<Vec<_>, _>>()?
                .into_iter(),
        )?,
        (
            AbiValueType::Boolean,
            AbiCardinality::Array,
            api::field_value::Kind::BooleanArray(values),
        ) => encode_fixed_array(values.values.iter().map(|value| vec![u8::from(*value)]))?,
        _ => return Err(EngineError::Function(FunctionError::InvalidInput)),
    };
    Ok(Some(bytes))
}

fn encode_fixed_array<I>(values: I) -> Result<Vec<u8>, EngineError>
where
    I: ExactSizeIterator<Item = Vec<u8>>,
{
    let mut output = u32::try_from(values.len())
        .map_err(|_| EngineError::Function(FunctionError::InvalidInput))?
        .to_le_bytes()
        .to_vec();
    for value in values {
        output.extend_from_slice(&value);
    }
    Ok(output)
}

fn encode_variable_array<'a, I>(values: I) -> Result<Vec<u8>, EngineError>
where
    I: ExactSizeIterator<Item = &'a [u8]>,
{
    let count = values.len();
    let data_start = 4_usize
        .checked_add(
            count
                .checked_mul(8)
                .ok_or(EngineError::Function(FunctionError::InvalidInput))?,
        )
        .ok_or(EngineError::Function(FunctionError::InvalidInput))?;
    let mut output = vec![0_u8; data_start];
    output[..4].copy_from_slice(
        &u32::try_from(count)
            .map_err(|_| EngineError::Function(FunctionError::InvalidInput))?
            .to_le_bytes(),
    );
    let mut data = Vec::new();
    for (position, value) in values.enumerate() {
        let absolute = data_start
            .checked_add(data.len())
            .ok_or(EngineError::Function(FunctionError::InvalidInput))?;
        output[4 + position * 8..8 + position * 8].copy_from_slice(
            &u32::try_from(absolute)
                .map_err(|_| EngineError::Function(FunctionError::InvalidInput))?
                .to_le_bytes(),
        );
        output[8 + position * 8..12 + position * 8].copy_from_slice(
            &u32::try_from(value.len())
                .map_err(|_| EngineError::Function(FunctionError::InvalidInput))?
                .to_le_bytes(),
        );
        data.extend_from_slice(value);
    }
    output.extend_from_slice(&data);
    Ok(output)
}

fn canonical_float_bits(value: f64) -> u64 {
    if value == 0.0 {
        0.0_f64.to_bits()
    } else if value.is_nan() {
        f64::NAN.to_bits()
    } else {
        value.to_bits()
    }
}

fn parse_scaled_decimal(value: &str, scale: u32) -> Result<i128, EngineError> {
    let negative = value.starts_with('-');
    let unsigned = value.strip_prefix(['-', '+']).unwrap_or(value);
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if whole.is_empty()
        || !whole.bytes().all(|byte| byte.is_ascii_digit())
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
        || fraction.len() > scale as usize
    {
        return Err(EngineError::Function(FunctionError::InvalidInput));
    }
    let mut digits = String::with_capacity(whole.len() + scale as usize);
    digits.push_str(whole);
    digits.push_str(fraction);
    digits.extend(std::iter::repeat_n('0', scale as usize - fraction.len()));
    let parsed = digits
        .parse::<i128>()
        .map_err(|_| EngineError::Function(FunctionError::InvalidInput))?;
    Ok(if negative { -parsed } else { parsed })
}

fn parse_abi_date(value: &str) -> Result<i32, EngineError> {
    let date = NaiveDate::parse_from_str(value, "%Y-%m-%d")
        .map_err(|_| EngineError::Function(FunctionError::InvalidInput))?;
    let epoch = NaiveDate::from_ymd_opt(1970, 1, 1)
        .ok_or(EngineError::Function(FunctionError::InvalidInput))?;
    i32::try_from(date.signed_duration_since(epoch).num_days())
        .map_err(|_| EngineError::Function(FunctionError::InvalidInput))
}

fn parse_abi_timestamp(value: &str) -> Result<i64, EngineError> {
    DateTime::parse_from_rfc3339(value)
        .map(|value| value.timestamp_micros())
        .map_err(|_| EngineError::Function(FunctionError::InvalidInput))
}

fn query_response_with_format(
    result: QueryResult,
    include_explain: bool,
    request_id: &str,
    format: api::DocumentResponseFormat,
) -> Result<api::QueryResponse, EngineError> {
    let (documents, typed_documents) = document_payloads(result.documents, format)?;
    Ok(api::QueryResponse {
        documents,
        explain: include_explain.then(|| api_query_explain(result.explain)),
        request_id: request_id.to_owned(),
        next_cursor: result.next_cursor.unwrap_or_default(),
        distributed: None,
        typed_documents,
    })
}

fn document_payloads(
    documents: Vec<Document>,
    format: api::DocumentResponseFormat,
) -> Result<(Vec<Vec<u8>>, Vec<api::TypedDocument>), EngineError> {
    match format {
        api::DocumentResponseFormat::Typed => Ok((
            Vec::new(),
            documents
                .into_iter()
                .map(|document| api_typed_document(document.fields))
                .collect(),
        )),
        api::DocumentResponseFormat::Unspecified | api::DocumentResponseFormat::Json => Ok((
            documents
                .iter()
                .map(Document::to_json)
                .collect::<Result<_, _>>()?,
            Vec::new(),
        )),
    }
}

fn api_topology(topology: &Topology, request_id: String) -> api::TopologySnapshot {
    api::TopologySnapshot {
        cluster_id: topology.cluster_id.to_string(),
        epoch: topology.epoch,
        hash_algorithm: topology.hash_algorithm.clone(),
        partition_count: topology.partition_count,
        nodes: topology
            .nodes
            .iter()
            .map(|node| api::ClusterNode {
                node_id: node.id.clone(),
                client_endpoint: node.client_endpoint.clone(),
                internode_endpoint: node.internode_endpoint.clone(),
            })
            .collect(),
        owners: topology
            .owners
            .iter()
            .map(|owner| api::PartitionOwnership {
                partition_id: owner.partition_id,
                primary_node_id: owner.node_id.clone(),
            })
            .collect(),
        request_id,
    }
}

fn pruned_partition(
    topology: &Topology,
    catalog: &Catalog,
    collection: &str,
    expression: Option<&api::QueryExpression>,
    request_id: &str,
) -> Result<Option<u32>, Status> {
    let descriptor = catalog
        .get(collection)
        .map_err(|error| catalog_status(error, request_id))?;
    let key_field = descriptor
        .schema
        .fields
        .iter()
        .find(|field| field.key)
        .ok_or_else(|| {
            typed_status(
                Code::Internal,
                api::ErrorCode::Internal,
                "collection primary key is unavailable",
                request_id.to_owned(),
                false,
            )
        })?;
    let value = mandatory_key_equality(expression, &key_field.name);
    let Some(kind) = value.and_then(|value| value.kind.as_ref()) else {
        return Ok(None);
    };
    let partition = match kind {
        api::field_value::Kind::StringValue(value) => {
            topology.partition_for_key(ClusterKey::String(value))
        }
        api::field_value::Kind::Int64Value(value) => {
            topology.partition_for_key(ClusterKey::Int64(*value))
        }
        api::field_value::Kind::BytesValue(value) => {
            topology.partition_for_key(ClusterKey::Bytes(value))
        }
        _ => return Ok(None),
    }
    .map_err(|_| {
        typed_status(
            Code::Internal,
            api::ErrorCode::Internal,
            "cluster routing failed",
            request_id.to_owned(),
            false,
        )
    })?;
    Ok(Some(partition))
}

fn mandatory_key_equality<'a>(
    expression: Option<&'a api::QueryExpression>,
    key_field: &str,
) -> Option<&'a api::FieldValue> {
    match expression?.node.as_ref()? {
        api::query_expression::Node::Equals(equals) if equals.field == key_field => {
            equals.value.as_ref()
        }
        api::query_expression::Node::And(and) => and
            .children
            .iter()
            .find_map(|child| mandatory_key_equality(Some(child), key_field)),
        _ => None,
    }
}

fn add_explain(target: &mut api::QueryExplain, source: &api::QueryExplain) {
    target.candidate_documents = target
        .candidate_documents
        .saturating_add(source.candidate_documents);
    target.validated_documents = target
        .validated_documents
        .saturating_add(source.validated_documents);
    target.immutable_posting_lookups = target
        .immutable_posting_lookups
        .saturating_add(source.immutable_posting_lookups);
    target.mutable_records_scanned = target
        .mutable_records_scanned
        .saturating_add(source.mutable_records_scanned);
    target.mapped_index_bytes = target
        .mapped_index_bytes
        .saturating_add(source.mapped_index_bytes);
    target.custom_predicate_candidates = target
        .custom_predicate_candidates
        .saturating_add(source.custom_predicate_candidates);
    target.custom_predicate_matches = target
        .custom_predicate_matches
        .saturating_add(source.custom_predicate_matches);
    if target.plan.is_empty() {
        target.plan = format!(
            "distributed-map({}) -> identity-dedup -> global-limit",
            source.plan
        );
    }
}

fn status_error_code(status: &Status) -> api::ErrorCode {
    match status.code() {
        Code::Aborted | Code::FailedPrecondition => api::ErrorCode::TopologyChanged,
        Code::DeadlineExceeded | Code::Unavailable => api::ErrorCode::PartitionUnavailable,
        Code::ResourceExhausted => api::ErrorCode::ResourceExhausted,
        Code::InvalidArgument => api::ErrorCode::InvalidArgument,
        _ => api::ErrorCode::Internal,
    }
}

fn safe_partition_reason(status: &Status) -> String {
    match status.code() {
        Code::Aborted | Code::FailedPrecondition => "partition topology changed",
        Code::DeadlineExceeded => "partition deadline exceeded",
        Code::Unavailable => "partition owner unavailable",
        Code::ResourceExhausted => "partition resource limit exceeded",
        Code::InvalidArgument => "partition query rejected",
        _ => "partition query failed",
    }
    .to_owned()
}

fn decode_hex(value: &str) -> Option<Vec<u8>> {
    if value.len() % 2 != 0 {
        return None;
    }
    value
        .as_bytes()
        .chunks_exact(2)
        .map(|pair| {
            let high = (pair[0] as char).to_digit(16)?;
            let low = (pair[1] as char).to_digit(16)?;
            Some(((high << 4) | low) as u8)
        })
        .collect()
}

fn api_query_explain(explain: srotara_engine::QueryExplain) -> api::QueryExplain {
    api::QueryExplain {
        candidate_documents: explain.candidate_documents,
        validated_documents: explain.validated_documents,
        returned_documents: explain.returned_documents,
        immutable_posting_lookups: explain.immutable_posting_lookups,
        mutable_records_scanned: explain.mutable_records_scanned,
        mapped_index_bytes: explain.mapped_index_bytes,
        plan: explain.plan,
        custom_predicate_candidates: explain.custom_predicate_candidates,
        custom_predicate_matches: explain.custom_predicate_matches,
        partitions_planned: 1,
        partitions_completed: 1,
        coordinator_rows_buffered: 0,
        coordinator_bytes_received: 0,
        planning_ns: explain.planning_ns,
        cursor_ns: explain.cursor_ns,
        candidate_generation_ns: explain.candidate_generation_ns,
        document_resolution_ns: explain.document_resolution_ns,
        record_loading_ns: explain.record_loading_ns,
        predicate_ns: explain.predicate_ns,
        serialization_ns: explain.serialization_ns,
        primary_generation_probes: explain.primary_generation_probes,
        state_lock_wait_ns: explain.state_lock_wait_ns,
        state_lock_hold_ns: explain.state_lock_hold_ns,
        field_decode_ns: explain.field_decode_ns,
        record_bytes_read: explain.record_bytes_read,
        bytes_checksummed: explain.bytes_checksummed,
        fields_decoded: explain.fields_decoded,
    }
}

fn duration_ns(duration: Duration) -> u64 {
    u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX)
}

fn validate_batch_request(
    request: &api::ExecuteQueryBatchRequest,
    config: &QueryConfig,
    request_id: &str,
) -> Result<(), Status> {
    if !valid_correlation_id(&request.batch_id)
        || request.queries.is_empty()
        || request.queries.len() > config.max_batch_queries
        || usize::try_from(request.max_parallelism).unwrap_or(usize::MAX)
            > config.max_batch_parallelism
    {
        return Err(typed_status(
            Code::InvalidArgument,
            api::ErrorCode::InvalidBatch,
            "query batch identity, size, or parallelism is invalid",
            request_id.to_owned(),
            false,
        ));
    }
    let mut query_ids = HashSet::new();
    let mut deduplication_keys = HashSet::new();
    for item in &request.queries {
        if !valid_correlation_id(&item.query_id)
            || !valid_correlation_id(&item.deduplication_key)
            || !query_ids.insert(item.query_id.as_str())
            || !deduplication_keys.insert(item.deduplication_key.as_str())
            || item.timeout_ms > 300_000
        {
            return Err(typed_status(
                Code::InvalidArgument,
                api::ErrorCode::InvalidBatch,
                "query IDs, deduplication keys, or timeouts are invalid",
                request_id.to_owned(),
                false,
            ));
        }
    }
    Ok(())
}

#[derive(Debug)]
struct BatchScheduler {
    batch_id: String,
    request_id: String,
    pending: VecDeque<api::QueryBatchItem>,
    parallelism: usize,
    chunk_documents: usize,
    default_timeout_ms: u64,
    engine: Arc<DocumentEngine>,
    registry: Arc<FunctionRegistry>,
    catalog: Arc<Catalog>,
    global_permits: Arc<Semaphore>,
    failures: Arc<AtomicU64>,
    in_flight: Arc<AtomicU64>,
    sender: mpsc::Sender<Result<api::QueryBatchResponse, Status>>,
}

impl BatchScheduler {
    async fn run(mut self) {
        let mut tasks = JoinSet::new();
        loop {
            while tasks.len() < self.parallelism {
                let Some(item) = self.pending.pop_front() else {
                    break;
                };
                let engine = Arc::clone(&self.engine);
                let registry = Arc::clone(&self.registry);
                let catalog = Arc::clone(&self.catalog);
                let global_permits = Arc::clone(&self.global_permits);
                let in_flight = Arc::clone(&self.in_flight);
                let sender = self.sender.clone();
                let batch_id = self.batch_id.clone();
                let request_id = self.request_id.clone();
                let chunk_documents = self.chunk_documents;
                let default_timeout_ms = self.default_timeout_ms;
                tasks.spawn(async move {
                    let result = run_batch_item(
                        engine,
                        registry,
                        catalog,
                        global_permits,
                        in_flight,
                        item,
                        default_timeout_ms,
                    )
                    .await;
                    let failed = result.result.is_err();
                    let delivered =
                        send_batch_result(&sender, &batch_id, &request_id, chunk_documents, result)
                            .await
                            .is_ok();
                    (failed, delivered)
                });
            }
            let Some(joined) = tasks.join_next().await else {
                break;
            };
            let (failed, delivered) = match joined {
                Ok(result) => result,
                Err(_) => {
                    let _ = self
                        .sender
                        .send(Err(typed_status(
                            Code::Internal,
                            api::ErrorCode::Internal,
                            "query batch worker failed",
                            self.request_id.clone(),
                            true,
                        )))
                        .await;
                    tasks.abort_all();
                    break;
                }
            };
            if failed {
                self.failures.fetch_add(1, Ordering::Relaxed);
            }
            if !delivered {
                tasks.abort_all();
                break;
            }
        }
    }
}

#[derive(Debug)]
struct BatchItemResult {
    query_id: String,
    deduplication_key: String,
    fingerprint: Vec<u8>,
    include_explain: bool,
    response_format: api::DocumentResponseFormat,
    result: Result<QueryResult, api::ErrorDetail>,
}

async fn run_batch_item(
    engine: Arc<DocumentEngine>,
    registry: Arc<FunctionRegistry>,
    catalog: Arc<Catalog>,
    permits: Arc<Semaphore>,
    in_flight: Arc<AtomicU64>,
    item: api::QueryBatchItem,
    default_timeout_ms: u64,
) -> BatchItemResult {
    let fingerprint = Sha256::digest(
        item.query
            .as_ref()
            .map_or_else(Vec::new, Message::encode_to_vec),
    )
    .to_vec();
    let query_id = item.query_id;
    let deduplication_key = item.deduplication_key;
    let timeout_ms = if item.timeout_ms == 0 {
        default_timeout_ms
    } else {
        item.timeout_ms
    };
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    let Some(request) = item.query else {
        return invalid_batch_item(
            query_id,
            deduplication_key,
            fingerprint,
            "query request is required",
        );
    };
    let prepared = match prepare_query(request) {
        Ok(query) => query,
        Err(reason) => {
            return invalid_batch_item(query_id, deduplication_key, fingerprint, reason);
        }
    };
    let include_explain = prepared.include_explain;
    let response_format = prepared.response_format;
    let permit = match timeout_at(deadline, permits.acquire_owned()).await {
        Ok(Ok(permit)) => permit,
        Ok(Err(_)) => {
            return internal_batch_item(query_id, deduplication_key, fingerprint);
        }
        Err(_) => {
            return timeout_batch_item(query_id, deduplication_key, fingerprint);
        }
    };
    in_flight.fetch_add(1, Ordering::Relaxed);
    let in_flight_guard = InFlightGuard(in_flight);
    let cancellation = Arc::new(AtomicBool::new(false));
    let worker_cancellation = Arc::clone(&cancellation);
    let operation = tokio::task::spawn_blocking(move || {
        let _in_flight = in_flight_guard;
        let _permit = permit;
        execute_prepared_query(&engine, &registry, &catalog, prepared, worker_cancellation)
    });
    let result = match timeout_at(deadline, operation).await {
        Ok(Ok(result)) => result.map_err(|error| engine_error_detail(error, &query_id)),
        Ok(Err(_)) => Err(api_error_detail(
            api::ErrorCode::Internal,
            "query worker failed",
            &query_id,
            true,
        )),
        Err(_) => {
            cancellation.store(true, Ordering::Release);
            Err(api_error_detail(
                api::ErrorCode::DeadlineExceeded,
                "query item deadline exceeded",
                &query_id,
                true,
            ))
        }
    };
    BatchItemResult {
        query_id,
        deduplication_key,
        fingerprint,
        include_explain,
        response_format,
        result,
    }
}

#[derive(Debug)]
struct InFlightGuard(Arc<AtomicU64>);

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

fn invalid_batch_item(
    query_id: String,
    deduplication_key: String,
    fingerprint: Vec<u8>,
    reason: &'static str,
) -> BatchItemResult {
    BatchItemResult {
        result: Err(api_error_detail(
            api::ErrorCode::InvalidArgument,
            reason,
            &query_id,
            false,
        )),
        query_id,
        deduplication_key,
        fingerprint,
        include_explain: false,
        response_format: api::DocumentResponseFormat::Json,
    }
}

fn timeout_batch_item(
    query_id: String,
    deduplication_key: String,
    fingerprint: Vec<u8>,
) -> BatchItemResult {
    BatchItemResult {
        result: Err(api_error_detail(
            api::ErrorCode::DeadlineExceeded,
            "query item deadline exceeded",
            &query_id,
            true,
        )),
        query_id,
        deduplication_key,
        fingerprint,
        include_explain: false,
        response_format: api::DocumentResponseFormat::Json,
    }
}

fn internal_batch_item(
    query_id: String,
    deduplication_key: String,
    fingerprint: Vec<u8>,
) -> BatchItemResult {
    BatchItemResult {
        result: Err(api_error_detail(
            api::ErrorCode::Internal,
            "query scheduler is unavailable",
            &query_id,
            true,
        )),
        query_id,
        deduplication_key,
        fingerprint,
        include_explain: false,
        response_format: api::DocumentResponseFormat::Json,
    }
}

async fn send_batch_result(
    sender: &mpsc::Sender<Result<api::QueryBatchResponse, Status>>,
    batch_id: &str,
    request_id: &str,
    chunk_documents: usize,
    item: BatchItemResult,
) -> Result<(), ()> {
    let BatchItemResult {
        query_id,
        deduplication_key,
        fingerprint,
        include_explain,
        response_format,
        result,
    } = item;
    match result {
        Err(error) => sender
            .send(Ok(api::QueryBatchResponse {
                batch_id: batch_id.to_owned(),
                query_id,
                chunk_sequence: 0,
                response: None,
                error: Some(error),
                completed: true,
                deduplication_key,
                query_fingerprint: fingerprint,
                request_id: request_id.to_owned(),
            }))
            .await
            .map_err(|_| ()),
        Ok(result) => {
            let QueryResult {
                documents,
                explain,
                next_cursor,
            } = result;
            let (documents, typed_documents) =
                document_payloads(documents, response_format).map_err(|_| ())?;
            let mut documents = VecDeque::from(documents);
            let mut typed_documents = VecDeque::from(typed_documents);
            let document_count = documents.len().max(typed_documents.len());
            let total_chunks = document_count.max(1).div_ceil(chunk_documents);
            for sequence in 0..total_chunks {
                let json_take = chunk_documents.min(documents.len());
                let typed_take = chunk_documents.min(typed_documents.len());
                let chunk = documents.drain(..json_take).collect();
                let typed_chunk = typed_documents.drain(..typed_take).collect();
                let completed = sequence + 1 == total_chunks;
                sender
                    .send(Ok(api::QueryBatchResponse {
                        batch_id: batch_id.to_owned(),
                        query_id: query_id.clone(),
                        chunk_sequence: u32::try_from(sequence).unwrap_or(u32::MAX),
                        response: Some(api::QueryResponse {
                            documents: chunk,
                            explain: (completed && include_explain)
                                .then(|| api_query_explain(explain.clone())),
                            request_id: request_id.to_owned(),
                            next_cursor: completed
                                .then(|| next_cursor.clone())
                                .flatten()
                                .unwrap_or_default(),
                            distributed: None,
                            typed_documents: typed_chunk,
                        }),
                        error: None,
                        completed,
                        deduplication_key: deduplication_key.clone(),
                        query_fingerprint: fingerprint.clone(),
                        request_id: request_id.to_owned(),
                    }))
                    .await
                    .map_err(|_| ())?;
                tokio::task::yield_now().await;
            }
            Ok(())
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn send_distributed_batch_result(
    sender: &mpsc::Sender<Result<api::QueryBatchResponse, Status>>,
    batch_id: &str,
    request_id: &str,
    chunk_documents: usize,
    query_id: String,
    deduplication_key: String,
    fingerprint: Vec<u8>,
    result: Result<api::QueryResponse, Status>,
) -> Result<(), ()> {
    let response = match result {
        Err(status) => {
            return sender
                .send(Ok(api::QueryBatchResponse {
                    batch_id: batch_id.to_owned(),
                    query_id,
                    chunk_sequence: 0,
                    response: None,
                    error: Some(api_error_detail(
                        status_error_code(&status),
                        &safe_partition_reason(&status),
                        request_id,
                        matches!(
                            status.code(),
                            Code::Unavailable | Code::Aborted | Code::DeadlineExceeded
                        ),
                    )),
                    completed: true,
                    deduplication_key,
                    query_fingerprint: fingerprint,
                    request_id: request_id.to_owned(),
                }))
                .await
                .map_err(|_| ());
        }
        Ok(response) => response,
    };
    let api::QueryResponse {
        documents,
        typed_documents,
        explain,
        next_cursor,
        distributed,
        ..
    } = response;
    let mut documents: VecDeque<_> = documents.into();
    let mut typed_documents: VecDeque<_> = typed_documents.into();
    let document_count = documents.len().max(typed_documents.len());
    let total_chunks = document_count.max(1).div_ceil(chunk_documents);
    for sequence in 0..total_chunks {
        let completed = sequence + 1 == total_chunks;
        let take = chunk_documents.min(documents.len());
        let typed_take = chunk_documents.min(typed_documents.len());
        let chunk = documents.drain(..take).collect();
        let typed_chunk = typed_documents.drain(..typed_take).collect();
        sender
            .send(Ok(api::QueryBatchResponse {
                batch_id: batch_id.to_owned(),
                query_id: query_id.clone(),
                chunk_sequence: u32::try_from(sequence).unwrap_or(u32::MAX),
                response: Some(api::QueryResponse {
                    documents: chunk,
                    explain: completed.then(|| explain.clone()).flatten(),
                    request_id: request_id.to_owned(),
                    next_cursor: if completed {
                        next_cursor.clone()
                    } else {
                        String::new()
                    },
                    distributed: completed.then(|| distributed.clone()).flatten(),
                    typed_documents: typed_chunk,
                }),
                error: None,
                completed,
                deduplication_key: deduplication_key.clone(),
                query_fingerprint: fingerprint.clone(),
                request_id: request_id.to_owned(),
            }))
            .await
            .map_err(|_| ())?;
    }
    Ok(())
}

fn query_expression(input: Option<api::QueryExpression>) -> Result<Expression, &'static str> {
    let node = input
        .and_then(|expression| expression.node)
        .ok_or("query expression is required")?;
    Ok(match node {
        api::query_expression::Node::Equals(predicate) => Expression::Equals {
            field: predicate.field,
            value: query_value(predicate.value)?,
        },
        api::query_expression::Node::Range(predicate) => Expression::Range {
            field: predicate.field,
            lower: query_bound(predicate.lower)?,
            upper: query_bound(predicate.upper)?,
        },
        api::query_expression::Node::Residual(predicate) => Expression::Residual {
            field: predicate.field,
            operator: match api::ComparisonOperator::try_from(predicate.operator)
                .map_err(|_| "residual comparison operator is invalid")?
            {
                api::ComparisonOperator::Eq => ComparisonOperator::Eq,
                api::ComparisonOperator::Ne => ComparisonOperator::Ne,
                api::ComparisonOperator::Lt => ComparisonOperator::Lt,
                api::ComparisonOperator::Le => ComparisonOperator::Le,
                api::ComparisonOperator::Gt => ComparisonOperator::Gt,
                api::ComparisonOperator::Ge => ComparisonOperator::Ge,
                api::ComparisonOperator::Unspecified => {
                    return Err("residual comparison operator is required");
                }
            },
            value: query_value(predicate.value)?,
        },
        api::query_expression::Node::And(group) => Expression::And(
            group
                .children
                .into_iter()
                .map(|child| query_expression(Some(child)))
                .collect::<Result<_, _>>()?,
        ),
        api::query_expression::Node::Or(group) => Expression::Or(
            group
                .children
                .into_iter()
                .map(|child| query_expression(Some(child)))
                .collect::<Result<_, _>>()?,
        ),
        api::query_expression::Node::Not(group) => {
            Expression::Not(Box::new(query_expression(group.child.map(|child| *child))?))
        }
    })
}

fn query_bound(input: Option<api::QueryBound>) -> Result<Option<QueryBound>, &'static str> {
    input
        .map(|bound| {
            Ok(QueryBound {
                value: query_value(bound.value)?,
                inclusive: bound.inclusive,
            })
        })
        .transpose()
}

fn query_value(input: Option<api::FieldValue>) -> Result<QueryValue, &'static str> {
    let kind = input
        .and_then(|value| value.kind)
        .ok_or("query equality value is required")?;
    Ok(match kind {
        api::field_value::Kind::NullValue(value)
            if api::NullValue::try_from(value).ok() == Some(api::NullValue::Null) =>
        {
            QueryValue::Null
        }
        api::field_value::Kind::StringValue(value) => QueryValue::String(value),
        api::field_value::Kind::Int64Value(value) => QueryValue::Int64(value),
        api::field_value::Kind::Float64Value(value) => QueryValue::Float64(value),
        api::field_value::Kind::DecimalValue(value) => QueryValue::Decimal(value),
        api::field_value::Kind::DateValue(value) => QueryValue::Date(value),
        api::field_value::Kind::TimestampValue(value) => QueryValue::Timestamp(value),
        api::field_value::Kind::BooleanValue(value) => QueryValue::Boolean(value),
        api::field_value::Kind::BytesValue(value) => QueryValue::Bytes(value),
        _ => return Err("query equality requires one scalar or null value"),
    })
}

fn function_descriptor(
    input: Option<api::FunctionDescriptor>,
) -> Result<FunctionDescriptor, &'static str> {
    let input = input.ok_or("function descriptor is required")?;
    if !input.collection_id.is_empty() {
        return Err("function collection ID is assigned by the server");
    }
    let digest: [u8; 32] = input
        .sha256_digest
        .try_into()
        .map_err(|_| "function SHA-256 digest must contain 32 bytes")?;
    let policy = input
        .resource_policy
        .ok_or("function resource policy is required")?;
    Ok(FunctionDescriptor {
        collection: input.collection,
        collection_id: [0; 16],
        name: input.name,
        version: input.semantic_version,
        abi_version: u16::try_from(input.abi_version)
            .map_err(|_| "function ABI version is invalid")?,
        digest,
        signature: input.signature,
        signer: input.signer,
        fields: input
            .fields
            .into_iter()
            .map(function_field)
            .collect::<Result<_, _>>()?,
        arguments: input
            .arguments
            .into_iter()
            .map(function_field)
            .collect::<Result<_, _>>()?,
        limits: ExecutionLimits {
            fuel: policy.fuel,
            wall_time: Duration::from_micros(policy.wall_time_micros),
            memory_bytes: usize::try_from(policy.memory_bytes)
                .map_err(|_| "function memory limit is invalid")?,
            input_bytes: usize::try_from(policy.input_bytes)
                .map_err(|_| "function input limit is invalid")?,
            output_bytes: usize::try_from(policy.output_bytes)
                .map_err(|_| "function output limit is invalid")?,
            wasm_stack_bytes: usize::try_from(policy.wasm_stack_bytes)
                .map_err(|_| "function stack limit is invalid")?,
            candidate_count: usize::try_from(policy.candidate_count)
                .map_err(|_| "function candidate limit is invalid")?,
        },
        registration_sequence: 0,
    })
}

fn function_field(input: api::FunctionField) -> Result<FunctionField, &'static str> {
    let value_type = match api::ValueType::try_from(input.value_type).ok() {
        Some(api::ValueType::String) => AbiValueType::String,
        Some(api::ValueType::Int64) => AbiValueType::Int64,
        Some(api::ValueType::Float64) => AbiValueType::Float64,
        Some(api::ValueType::Decimal) => AbiValueType::Decimal,
        Some(api::ValueType::Date) => AbiValueType::Date,
        Some(api::ValueType::Timestamp) => AbiValueType::Timestamp,
        Some(api::ValueType::Boolean) => AbiValueType::Boolean,
        Some(api::ValueType::Bytes) => AbiValueType::Bytes,
        _ => return Err("function field type is invalid"),
    };
    let cardinality = match api::Cardinality::try_from(input.cardinality).ok() {
        Some(api::Cardinality::Scalar) => AbiCardinality::Scalar,
        Some(api::Cardinality::Array) => AbiCardinality::Array,
        _ => return Err("function field cardinality is invalid"),
    };
    Ok(FunctionField {
        name: input.name,
        value_type,
        cardinality,
        nullable: input.nullable,
        decimal_scale: input.decimal_scale,
    })
}

fn validate_function_schema(
    catalog: &Catalog,
    descriptor: &FunctionDescriptor,
) -> Result<[u8; 16], &'static str> {
    let collection = catalog
        .get(&descriptor.collection)
        .map_err(|_| "function collection is not registered")?;
    for declared in &descriptor.fields {
        let schema = collection
            .schema
            .fields
            .iter()
            .find(|field| field.name == declared.name)
            .ok_or("function declares an unknown collection field")?;
        if catalog_abi_type(schema.value_type) != declared.value_type
            || catalog_abi_cardinality(schema.cardinality) != declared.cardinality
            || declared.value_type == AbiValueType::Decimal
                && declared.decimal_scale.map(|value| value as u16) != schema.scale
        {
            return Err("function field does not match the collection schema");
        }
    }
    Ok(*collection.collection_id.as_bytes())
}

fn api_function_descriptor(input: FunctionDescriptor) -> api::FunctionDescriptor {
    api::FunctionDescriptor {
        collection: input.collection,
        collection_id: input.collection_id.to_vec(),
        name: input.name,
        semantic_version: input.version,
        abi_version: u32::from(input.abi_version),
        sha256_digest: input.digest.to_vec(),
        signature: input.signature,
        signer: input.signer,
        fields: input.fields.into_iter().map(api_function_field).collect(),
        arguments: input
            .arguments
            .into_iter()
            .map(api_function_field)
            .collect(),
        resource_policy: Some(api::FunctionResourcePolicy {
            fuel: input.limits.fuel,
            wall_time_micros: input
                .limits
                .wall_time
                .as_micros()
                .try_into()
                .unwrap_or(u64::MAX),
            memory_bytes: input.limits.memory_bytes.try_into().unwrap_or(u64::MAX),
            input_bytes: input.limits.input_bytes.try_into().unwrap_or(u64::MAX),
            output_bytes: input.limits.output_bytes.try_into().unwrap_or(u64::MAX),
            wasm_stack_bytes: input.limits.wasm_stack_bytes.try_into().unwrap_or(u64::MAX),
            candidate_count: input.limits.candidate_count.try_into().unwrap_or(u64::MAX),
        }),
        registration_sequence: input.registration_sequence,
    }
}

fn api_function_field(input: FunctionField) -> api::FunctionField {
    api::FunctionField {
        name: input.name,
        value_type: match input.value_type {
            AbiValueType::String => api::ValueType::String,
            AbiValueType::Int64 => api::ValueType::Int64,
            AbiValueType::Float64 => api::ValueType::Float64,
            AbiValueType::Decimal => api::ValueType::Decimal,
            AbiValueType::Date => api::ValueType::Date,
            AbiValueType::Timestamp => api::ValueType::Timestamp,
            AbiValueType::Boolean => api::ValueType::Boolean,
            AbiValueType::Bytes => api::ValueType::Bytes,
        }
        .into(),
        cardinality: match input.cardinality {
            AbiCardinality::Scalar => api::Cardinality::Scalar,
            AbiCardinality::Array => api::Cardinality::Array,
        }
        .into(),
        nullable: input.nullable,
        decimal_scale: input.decimal_scale,
    }
}

fn collection_definition(
    input: Option<api::CollectionDefinition>,
) -> Result<catalog::CollectionDefinition, &'static str> {
    let input = input.ok_or("collection definition is required")?;
    let fields = input
        .fields
        .into_iter()
        .map(field_definition)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(catalog::CollectionDefinition {
        name: input.name,
        schema_version: if input.schema_version == 0 {
            1
        } else {
            input.schema_version
        },
        expiration: expiration_policy(input.expiration)?,
        fields,
    })
}

#[derive(Clone, Debug)]
enum EngineDocumentInput {
    Json(Vec<u8>),
    Typed(Vec<DocumentField>),
}

fn document_input(input: Option<api::DocumentInput>) -> Result<EngineDocumentInput, &'static str> {
    let representation = input
        .and_then(|input| input.representation)
        .ok_or("document representation is required")?;
    match representation {
        api::document_input::Representation::Json(bytes) => {
            if bytes.is_empty() {
                Err("JSON document is empty")
            } else {
                Ok(EngineDocumentInput::Json(bytes))
            }
        }
        api::document_input::Representation::Typed(document) => {
            let mut names = HashSet::with_capacity(document.fields.len());
            let mut fields = Vec::with_capacity(document.fields.len());
            for field in document.fields {
                if field.name.is_empty() || !names.insert(field.name.clone()) {
                    return Err("typed field name is empty or duplicated");
                }
                fields.push(DocumentField {
                    name: field.name,
                    value: typed_value(field.value)?,
                });
            }
            Ok(EngineDocumentInput::Typed(fields))
        }
    }
}

fn typed_value(input: Option<api::FieldValue>) -> Result<DocumentValue, &'static str> {
    let kind = input
        .and_then(|input| input.kind)
        .ok_or("typed field value is required")?;
    Ok(match kind {
        api::field_value::Kind::NullValue(value) => {
            if api::NullValue::try_from(value).ok() != Some(api::NullValue::Null) {
                return Err("null field value is invalid");
            }
            DocumentValue::Null
        }
        api::field_value::Kind::StringValue(value) => DocumentValue::String(value),
        api::field_value::Kind::Int64Value(value) => DocumentValue::Int64(value),
        api::field_value::Kind::Float64Value(value) => DocumentValue::Float64(value),
        api::field_value::Kind::DecimalValue(value) => DocumentValue::Decimal(value),
        api::field_value::Kind::DateValue(value) => DocumentValue::Date(value),
        api::field_value::Kind::TimestampValue(value) => DocumentValue::Timestamp(value),
        api::field_value::Kind::BooleanValue(value) => DocumentValue::Boolean(value),
        api::field_value::Kind::BytesValue(value) => DocumentValue::Bytes(value),
        api::field_value::Kind::StringArray(values) => DocumentValue::StringArray(values.values),
        api::field_value::Kind::Int64Array(values) => DocumentValue::Int64Array(values.values),
        api::field_value::Kind::Float64Array(values) => DocumentValue::Float64Array(values.values),
        api::field_value::Kind::DecimalArray(values) => DocumentValue::DecimalArray(values.values),
        api::field_value::Kind::DateArray(values) => DocumentValue::DateArray(values.values),
        api::field_value::Kind::TimestampArray(values) => {
            DocumentValue::TimestampArray(values.values)
        }
        api::field_value::Kind::BooleanArray(values) => DocumentValue::BooleanArray(values.values),
        api::field_value::Kind::BytesArray(values) => DocumentValue::BytesArray(values.values),
    })
}

fn expiration_input(
    input: Option<api::DocumentExpiration>,
) -> Result<ExpirationInput, &'static str> {
    match input.and_then(|input| input.expiration) {
        None => Ok(ExpirationInput::Default),
        Some(api::document_expiration::Expiration::TtlSeconds(value)) if value > 0 => {
            Ok(ExpirationInput::TtlSeconds(value))
        }
        Some(api::document_expiration::Expiration::ExpireAtUtcMicros(value)) => {
            Ok(ExpirationInput::ExpireAtUtcMicros(value))
        }
        Some(api::document_expiration::Expiration::TtlSeconds(_)) => {
            Err("document TTL must be positive")
        }
    }
}

fn primary_key(input: Option<api::PrimaryKey>) -> Result<PrimaryKey, &'static str> {
    match input.and_then(|input| input.value) {
        Some(api::primary_key::Value::StringValue(value)) if !value.is_empty() => {
            Ok(PrimaryKey::String(value))
        }
        Some(api::primary_key::Value::Int64Value(value)) => Ok(PrimaryKey::Int64(value)),
        Some(api::primary_key::Value::BytesValue(value)) if !value.is_empty() => {
            Ok(PrimaryKey::Bytes(value))
        }
        _ => Err("primary key is required and must be non-empty"),
    }
}

fn response_format(value: i32) -> Result<api::DocumentResponseFormat, &'static str> {
    match api::DocumentResponseFormat::try_from(value)
        .map_err(|_| "document response format is invalid")?
    {
        api::DocumentResponseFormat::Unspecified | api::DocumentResponseFormat::Json => {
            Ok(api::DocumentResponseFormat::Json)
        }
        api::DocumentResponseFormat::Typed => Ok(api::DocumentResponseFormat::Typed),
    }
}

fn api_document(
    document: Document,
    request_id: String,
    format: api::DocumentResponseFormat,
    include_metadata: bool,
) -> Result<api::DocumentResponse, EngineError> {
    let metadata = include_metadata.then(|| api_document_metadata(document.metadata));
    let (document_json, typed_document) = match format {
        api::DocumentResponseFormat::Typed => {
            (Vec::new(), Some(api_typed_document(document.fields)))
        }
        api::DocumentResponseFormat::Unspecified | api::DocumentResponseFormat::Json => {
            (document.to_json()?, None)
        }
    };
    Ok(api::DocumentResponse {
        collection: document.collection,
        document_json,
        metadata,
        request_id,
        typed_document,
    })
}

fn api_typed_document(fields: Vec<DocumentField>) -> api::TypedDocument {
    api::TypedDocument {
        fields: fields
            .into_iter()
            .map(|field| api::TypedField {
                name: field.name,
                value: Some(api_field_value(field.value)),
            })
            .collect(),
    }
}

fn api_field_value(value: DocumentValue) -> api::FieldValue {
    use api::field_value::Kind;
    let kind = match value {
        DocumentValue::Null => Kind::NullValue(api::NullValue::Null as i32),
        DocumentValue::String(value) => Kind::StringValue(value),
        DocumentValue::Int64(value) => Kind::Int64Value(value),
        DocumentValue::Float64(value) => Kind::Float64Value(value),
        DocumentValue::Decimal(value) => Kind::DecimalValue(value),
        DocumentValue::Date(value) => Kind::DateValue(value),
        DocumentValue::Timestamp(value) => Kind::TimestampValue(value),
        DocumentValue::Boolean(value) => Kind::BooleanValue(value),
        DocumentValue::Bytes(value) => Kind::BytesValue(value),
        DocumentValue::StringArray(values) => Kind::StringArray(api::StringArray { values }),
        DocumentValue::Int64Array(values) => Kind::Int64Array(api::Int64Array { values }),
        DocumentValue::Float64Array(values) => Kind::Float64Array(api::Float64Array { values }),
        DocumentValue::DecimalArray(values) => Kind::DecimalArray(api::DecimalArray { values }),
        DocumentValue::DateArray(values) => Kind::DateArray(api::DateArray { values }),
        DocumentValue::TimestampArray(values) => {
            Kind::TimestampArray(api::TimestampArray { values })
        }
        DocumentValue::BooleanArray(values) => Kind::BooleanArray(api::BooleanArray { values }),
        DocumentValue::BytesArray(values) => Kind::BytesArray(api::BytesArray { values }),
    };
    api::FieldValue { kind: Some(kind) }
}

fn api_document_metadata(metadata: DocumentMetadata) -> api::DocumentMetadata {
    api::DocumentMetadata {
        document_id: metadata.document_id,
        document_version: metadata.document_version,
        commit_sequence: metadata.commit_sequence,
        effective_expiration_utc_micros: metadata
            .effective_expiration_utc_micros
            .unwrap_or(i64::MAX),
        visible_sequence: metadata.visible_sequence,
        durable_sequence: metadata.durable_sequence,
        replaced: metadata.replaced,
    }
}

fn engine_status(error: EngineError, request_id: &str) -> Status {
    let (grpc_code, error_code, reason, retryable) = engine_error_classification(&error);
    typed_status(
        grpc_code,
        error_code,
        reason,
        request_id.to_owned(),
        retryable,
    )
}

fn function_status(error: RegistryError, request_id: &str) -> Status {
    let (grpc, reason, retryable) = match error {
        RegistryError::Invalid | RegistryError::Function(FunctionError::InvalidInput) => (
            Code::InvalidArgument,
            "function registration is invalid",
            false,
        ),
        RegistryError::AlreadyExists => (
            Code::AlreadyExists,
            "function version already exists",
            false,
        ),
        RegistryError::NotFound => (Code::NotFound, "function version not found", false),
        RegistryError::ResourceLimit | RegistryError::Function(FunctionError::ResourceLimit) => (
            Code::ResourceExhausted,
            "function resource limit exceeded",
            true,
        ),
        RegistryError::Function(
            FunctionError::DigestMismatch
            | FunctionError::InvalidModule
            | FunctionError::ImportDenied,
        ) => (
            Code::InvalidArgument,
            "function module validation failed",
            false,
        ),
        RegistryError::Function(FunctionError::Cancelled) => {
            (Code::Cancelled, "function execution cancelled", false)
        }
        RegistryError::Function(FunctionError::ExecutionFailed) => {
            (Code::Internal, "function execution failed", false)
        }
        RegistryError::Storage(_) | RegistryError::Io(_) => {
            (Code::Internal, "function registry operation failed", true)
        }
    };
    typed_status(
        grpc,
        if grpc == Code::ResourceExhausted {
            api::ErrorCode::ResourceExhausted
        } else {
            api::ErrorCode::InvalidArgument
        },
        reason,
        request_id.to_owned(),
        retryable,
    )
}

fn engine_error_detail(error: EngineError, request_id: &str) -> api::ErrorDetail {
    let (_, code, reason, retryable) = engine_error_classification(&error);
    api_error_detail(code, reason, request_id, retryable)
}

fn engine_error_classification(error: &EngineError) -> (Code, api::ErrorCode, &'static str, bool) {
    match error {
        EngineError::CollectionNotFound => (
            Code::NotFound,
            api::ErrorCode::CollectionNotFound,
            "collection not found",
            false,
        ),
        EngineError::DocumentNotFound => (
            Code::NotFound,
            api::ErrorCode::DocumentNotFound,
            "document not found",
            false,
        ),
        EngineError::Schema(_) | EngineError::Query(_) => (
            Code::InvalidArgument,
            api::ErrorCode::SchemaViolation,
            "document schema validation failed",
            false,
        ),
        EngineError::CursorInvalid => (
            Code::InvalidArgument,
            api::ErrorCode::CursorInvalid,
            "query cursor is invalid",
            false,
        ),
        EngineError::TypeMismatch(_) => (
            Code::InvalidArgument,
            api::ErrorCode::TypeMismatch,
            "document field type mismatch",
            false,
        ),
        EngineError::InvalidExpiration => (
            Code::InvalidArgument,
            api::ErrorCode::InvalidExpiration,
            "document expiration is invalid",
            false,
        ),
        EngineError::ResourceExhausted => (
            Code::ResourceExhausted,
            api::ErrorCode::ResourceExhausted,
            "document mutable storage is at capacity",
            true,
        ),
        EngineError::Function(error) => match error {
            FunctionError::ResourceLimit => (
                Code::ResourceExhausted,
                api::ErrorCode::ResourceExhausted,
                "function resource limit exceeded",
                true,
            ),
            FunctionError::Cancelled => (
                Code::Cancelled,
                api::ErrorCode::DeadlineExceeded,
                "function execution cancelled",
                false,
            ),
            FunctionError::InvalidInput => (
                Code::InvalidArgument,
                api::ErrorCode::InvalidArgument,
                "function input is invalid",
                false,
            ),
            _ => (
                Code::Internal,
                api::ErrorCode::Internal,
                "function execution failed",
                false,
            ),
        },
        EngineError::FlushFailed => (
            Code::Unavailable,
            api::ErrorCode::FlushFailed,
            "document background flush failed",
            true,
        ),
        EngineError::DiskFull => (
            Code::ResourceExhausted,
            api::ErrorCode::DiskFull,
            "configured disk headroom is exhausted",
            true,
        ),
        EngineError::Primary(_)
        | EngineError::Equality(_)
        | EngineError::Range(_)
        | EngineError::Recovery(_)
        | EngineError::Record(_)
        | EngineError::RecordSegment(_)
        | EngineError::Storage(_) => (
            Code::DataLoss,
            api::ErrorCode::StorageCorruption,
            "document storage validation failed",
            false,
        ),
        EngineError::Catalog(error) => match error {
            CatalogError::NotFound => (
                Code::NotFound,
                api::ErrorCode::CollectionNotFound,
                "collection not found",
                false,
            ),
            _ => (
                Code::Internal,
                api::ErrorCode::Internal,
                "catalog operation failed",
                true,
            ),
        },
        EngineError::Io(_) | EngineError::Poisoned => (
            Code::Internal,
            api::ErrorCode::Internal,
            "document storage operation failed",
            true,
        ),
    }
}

fn api_error_detail(
    code: api::ErrorCode,
    reason: &str,
    request_id: &str,
    retryable: bool,
) -> api::ErrorDetail {
    api::ErrorDetail {
        code: code as i32,
        reason: reason.to_owned(),
        request_id: request_id.to_owned(),
        retryable,
    }
}

fn field_definition(input: api::FieldDefinition) -> Result<catalog::FieldDefinition, &'static str> {
    let value_type =
        match api::ValueType::try_from(input.value_type).map_err(|_| "value type is invalid")? {
            api::ValueType::String => catalog::ValueType::String,
            api::ValueType::Int64 => catalog::ValueType::Int64,
            api::ValueType::Float64 => catalog::ValueType::Float64,
            api::ValueType::Decimal => catalog::ValueType::Decimal,
            api::ValueType::Date => catalog::ValueType::Date,
            api::ValueType::Timestamp => catalog::ValueType::Timestamp,
            api::ValueType::Boolean => catalog::ValueType::Boolean,
            api::ValueType::Bytes => catalog::ValueType::Bytes,
            api::ValueType::Unspecified => return Err("value type is required"),
        };
    let cardinality = match api::Cardinality::try_from(input.cardinality)
        .map_err(|_| "cardinality is invalid")?
    {
        api::Cardinality::Unspecified | api::Cardinality::Scalar => catalog::Cardinality::Scalar,
        api::Cardinality::Array => catalog::Cardinality::Array,
    };
    let index = input
        .index
        .map(|definition| {
            let index_type = match api::IndexType::try_from(definition.r#type)
                .map_err(|_| "index type is invalid")?
            {
                api::IndexType::String => catalog::IndexType::String,
                api::IndexType::Numeric => catalog::IndexType::Numeric,
                api::IndexType::Date => catalog::IndexType::Date,
                api::IndexType::Timestamp => catalog::IndexType::Timestamp,
                api::IndexType::Unspecified => return Err("index type is required"),
            };
            Ok(catalog::IndexDefinition { index_type })
        })
        .transpose()?;
    Ok(catalog::FieldDefinition {
        name: input.name,
        value_type,
        cardinality,
        key: input.key,
        index,
        nullable: input.nullable,
        precision: input
            .precision
            .map(|value| u16::try_from(value).map_err(|_| "decimal precision is too large"))
            .transpose()?,
        scale: input
            .scale
            .map(|value| u16::try_from(value).map_err(|_| "decimal scale is too large"))
            .transpose()?,
    })
}

fn expiration_policy(
    input: Option<api::ExpirationPolicy>,
) -> Result<catalog::ExpirationPolicy, &'static str> {
    let Some(input) = input else {
        return Ok(catalog::ExpirationPolicy::default());
    };
    let document_override = match api::DocumentOverride::try_from(input.document_override)
        .map_err(|_| "document override policy is invalid")?
    {
        api::DocumentOverride::Unspecified | api::DocumentOverride::Deny => {
            catalog::DocumentOverride::Deny
        }
        api::DocumentOverride::ShortenOnly => catalog::DocumentOverride::ShortenOnly,
        api::DocumentOverride::Any => catalog::DocumentOverride::Any,
    };
    Ok(catalog::ExpirationPolicy {
        default_ttl_seconds: input.default_ttl_seconds,
        max_ttl_seconds: input.max_ttl_seconds,
        document_override,
    })
}

fn collection_descriptor(input: catalog::CollectionDescriptor) -> api::CollectionDescriptor {
    api::CollectionDescriptor {
        collection_id: input.collection_id.to_string(),
        name: input.name,
        schema_version: input.schema.version,
        schema_fingerprint: input.schema.fingerprint.to_vec(),
        fields: input
            .schema
            .fields
            .into_iter()
            .map(|field| api::NormalizedField {
                field_id: u32::from(field.field_id),
                name: field.name,
                value_type: api_value_type(field.value_type) as i32,
                cardinality: api_cardinality(field.cardinality) as i32,
                key: field.key,
                index_type: field
                    .index
                    .map_or(api::IndexType::Unspecified, api_index_type)
                    as i32,
                indexed: field.index.is_some(),
                nullable: field.nullable,
                precision: field.precision.map(u32::from),
                scale: field.scale.map(u32::from),
            })
            .collect(),
        config_version: input.config_version,
        expiration: Some(api_expiration(input.expiration)),
        manifest_generation: input.manifest_generation,
    }
}

fn api_value_type(value: catalog::ValueType) -> api::ValueType {
    match value {
        catalog::ValueType::String => api::ValueType::String,
        catalog::ValueType::Int64 => api::ValueType::Int64,
        catalog::ValueType::Float64 => api::ValueType::Float64,
        catalog::ValueType::Decimal => api::ValueType::Decimal,
        catalog::ValueType::Date => api::ValueType::Date,
        catalog::ValueType::Timestamp => api::ValueType::Timestamp,
        catalog::ValueType::Boolean => api::ValueType::Boolean,
        catalog::ValueType::Bytes => api::ValueType::Bytes,
    }
}

fn api_cardinality(value: catalog::Cardinality) -> api::Cardinality {
    match value {
        catalog::Cardinality::Scalar => api::Cardinality::Scalar,
        catalog::Cardinality::Array => api::Cardinality::Array,
    }
}

fn api_index_type(value: catalog::IndexType) -> api::IndexType {
    match value {
        catalog::IndexType::String => api::IndexType::String,
        catalog::IndexType::Numeric => api::IndexType::Numeric,
        catalog::IndexType::Date => api::IndexType::Date,
        catalog::IndexType::Timestamp => api::IndexType::Timestamp,
    }
}

fn api_expiration(value: catalog::ExpirationPolicy) -> api::ExpirationPolicy {
    let document_override = match value.document_override {
        catalog::DocumentOverride::Deny => api::DocumentOverride::Deny,
        catalog::DocumentOverride::ShortenOnly => api::DocumentOverride::ShortenOnly,
        catalog::DocumentOverride::Any => api::DocumentOverride::Any,
    };
    api::ExpirationPolicy {
        default_ttl_seconds: value.default_ttl_seconds,
        max_ttl_seconds: value.max_ttl_seconds,
        document_override: document_override as i32,
    }
}

fn collection_operation(
    value: catalog::CollectionOperation,
    request_id: String,
) -> api::CollectionOperation {
    let state = match value.state {
        catalog::OperationState::Pending => api::OperationState::Pending,
        catalog::OperationState::Completed => api::OperationState::Completed,
        catalog::OperationState::PendingReclamation => api::OperationState::PendingReclamation,
        catalog::OperationState::Failed => api::OperationState::Failed,
    };
    api::CollectionOperation {
        operation_id: value.operation_id,
        state: state as i32,
        collection_name: value.collection_name,
        message: value.message,
        request_id,
    }
}

fn catalog_status(error: CatalogError, request_id: &str) -> Status {
    let (grpc_code, error_code, reason, retryable) = match error {
        CatalogError::Schema(SchemaError::InvalidPrimaryKey) => (
            Code::InvalidArgument,
            api::ErrorCode::InvalidPrimaryKeyType,
            "invalid primary key definition",
            false,
        ),
        CatalogError::Schema(_) => (
            Code::InvalidArgument,
            api::ErrorCode::SchemaViolation,
            "collection schema validation failed",
            false,
        ),
        CatalogError::AlreadyExists => (
            Code::AlreadyExists,
            api::ErrorCode::CollectionAlreadyExists,
            "collection already exists",
            false,
        ),
        CatalogError::NotFound => (
            Code::NotFound,
            api::ErrorCode::CollectionNotFound,
            "collection or operation not found",
            false,
        ),
        CatalogError::ConfigVersionConflict => (
            Code::Aborted,
            api::ErrorCode::ConfigVersionConflict,
            "collection configuration version conflict",
            true,
        ),
        CatalogError::IdempotencyConflict => (
            Code::AlreadyExists,
            api::ErrorCode::IdempotencyConflict,
            "idempotency key was already used for another mutation",
            false,
        ),
        CatalogError::InvalidPageToken => (
            Code::InvalidArgument,
            api::ErrorCode::PageTokenInvalid,
            "invalid or stale page token",
            false,
        ),
        CatalogError::InvalidPageSize | CatalogError::InvalidIdempotencyKey => (
            Code::InvalidArgument,
            api::ErrorCode::InvalidArgument,
            "collection request is invalid",
            false,
        ),
        CatalogError::Format(_) => (
            Code::DataLoss,
            api::ErrorCode::StorageCorruption,
            "catalog storage validation failed",
            false,
        ),
        CatalogError::Io(_) | CatalogError::Poisoned => (
            Code::Internal,
            api::ErrorCode::Internal,
            "catalog operation failed",
            true,
        ),
    };
    typed_status(
        grpc_code,
        error_code,
        reason,
        request_id.to_owned(),
        retryable,
    )
}

fn typed_status(
    grpc_code: Code,
    error_code: api::ErrorCode,
    reason: &'static str,
    request_id: String,
    retryable: bool,
) -> Status {
    let detail = api::ErrorDetail {
        code: error_code.into(),
        reason: reason.to_owned(),
        request_id,
        retryable,
    };
    Status::with_details(grpc_code, reason, Bytes::from(detail.encode_to_vec()))
}

fn redirect_status(
    partition_id: u32,
    topology_epoch: u64,
    endpoint: &str,
    request_id: &str,
) -> Status {
    let mut status = typed_status(
        Code::FailedPrecondition,
        api::ErrorCode::TopologyChanged,
        "request must be retried at the current partition owner",
        request_id.to_owned(),
        true,
    );
    if let Ok(value) = endpoint.parse() {
        status
            .metadata_mut()
            .insert(REDIRECT_ENDPOINT_HEADER, value);
    }
    if let Ok(value) = partition_id.to_string().parse() {
        status.metadata_mut().insert(PARTITION_ID_HEADER, value);
    }
    if let Ok(value) = topology_epoch.to_string().parse() {
        status.metadata_mut().insert(TOPOLOGY_EPOCH_HEADER, value);
    }
    status
}

fn valid_correlation_id(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b':' | b'-'))
}

#[cfg(test)]
mod function_argument_tests {
    use super::*;

    fn field(
        value_type: AbiValueType,
        cardinality: AbiCardinality,
        nullable: bool,
    ) -> FunctionField {
        FunctionField {
            name: "argument".to_owned(),
            value_type,
            cardinality,
            nullable,
            decimal_scale: (value_type == AbiValueType::Decimal).then_some(2),
        }
    }

    #[test]
    fn encodes_scalar_array_and_whole_value_null_arguments() {
        let scalar = encode_function_argument(
            Some(api::FieldValue {
                kind: Some(api::field_value::Kind::Int64Value(-42)),
            }),
            &field(AbiValueType::Int64, AbiCardinality::Scalar, false),
        )
        .expect("scalar")
        .expect("non-null");
        assert_eq!(scalar, (-42_i64).to_le_bytes());

        let array = encode_function_argument(
            Some(api::FieldValue {
                kind: Some(api::field_value::Kind::StringArray(api::StringArray {
                    values: vec!["same".to_owned(), "same".to_owned(), String::new()],
                })),
            }),
            &field(AbiValueType::String, AbiCardinality::Array, false),
        )
        .expect("array")
        .expect("non-null");
        let frame = encode_input_frame(
            &[],
            &[AbiEntry {
                id: 1,
                value_type: AbiValueType::String,
                cardinality: AbiCardinality::Array,
                value: Some(&array),
            }],
            1_024,
        )
        .expect("array is canonical");
        assert!(srotara_functions::validate_frame(&frame, 1_024).is_ok());

        let null = encode_function_argument(
            Some(api::FieldValue {
                kind: Some(api::field_value::Kind::NullValue(
                    api::NullValue::Null.into(),
                )),
            }),
            &field(AbiValueType::Bytes, AbiCardinality::Array, true),
        )
        .expect("nullable");
        assert!(null.is_none());
    }

    #[test]
    fn rejects_argument_type_mismatch_and_non_nullable_null() {
        assert!(
            encode_function_argument(
                Some(api::FieldValue {
                    kind: Some(api::field_value::Kind::StringValue("42".to_owned())),
                }),
                &field(AbiValueType::Int64, AbiCardinality::Scalar, false),
            )
            .is_err()
        );
        assert!(
            encode_function_argument(
                Some(api::FieldValue {
                    kind: Some(api::field_value::Kind::NullValue(
                        api::NullValue::Null.into()
                    )),
                }),
                &field(AbiValueType::Bytes, AbiCardinality::Scalar, false),
            )
            .is_err()
        );
    }
}
