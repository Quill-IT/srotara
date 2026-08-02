use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::{Parser, ValueEnum};
use hdrhistogram::Histogram;
use serde::Serialize;
use srotara_api::v1 as api;
use srotara_api::v1::document_service_client::DocumentServiceClient;
use srotara_api::v1::query_service_client::QueryServiceClient;
use thiserror::Error;
use tokio::sync::{Barrier, mpsc};
use tokio::time::{Instant, sleep_until};
use tonic::Request;
use tonic::metadata::MetadataValue;
use tonic::transport::{Channel, Endpoint};
use uuid::Uuid;

const MAX_LATENCY_MICROSECONDS: u64 = 60_000_000;

#[derive(Clone, Copy, Debug, ValueEnum)]
enum Operation {
    KeyHit,
    KeyMiss,
    StringEquality,
    NumericRange,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum LoadModel {
    OpenLoop,
    ClosedLoop,
}

impl LoadModel {
    const fn name(self) -> &'static str {
        match self {
            Self::OpenLoop => "open-loop",
            Self::ClosedLoop => "closed-loop",
        }
    }
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum KeyType {
    String,
    Int64,
}

impl KeyType {
    const fn name(self) -> &'static str {
        match self {
            Self::String => "string",
            Self::Int64 => "int64",
        }
    }
}

impl Operation {
    const fn name(self) -> &'static str {
        match self {
            Self::KeyHit => "key-hit",
            Self::KeyMiss => "key-miss",
            Self::StringEquality => "string-equality",
            Self::NumericRange => "numeric-range",
        }
    }
}

#[derive(Clone, Debug, Parser)]
#[command(name = "open-loop-load")]
struct Arguments {
    /// Srotara gRPC endpoint, for example http://127.0.0.1:7777.
    #[arg(long)]
    endpoint: String,
    #[arg(long)]
    collection: String,
    #[arg(long, value_enum)]
    operation: Operation,
    #[arg(long, value_enum, default_value_t = LoadModel::OpenLoop)]
    load_model: LoadModel,
    /// Offered arrivals per second, independent of response completion.
    #[arg(long)]
    target_rps: Option<u64>,
    #[arg(long, default_value_t = 60)]
    duration_seconds: u64,
    #[arg(long, default_value_t = 10)]
    warmup_seconds: u64,
    #[arg(long, default_value_t = 32)]
    workers: usize,
    /// Independently established HTTP/2 channels, distributed round-robin across workers.
    #[arg(long, default_value_t = 1)]
    channels: usize,
    /// Bounded scheduled work per worker; full queues reject arrivals.
    #[arg(long, default_value_t = 256)]
    queue_per_worker: usize,
    /// Deterministic key population size.
    #[arg(long)]
    records: u64,
    #[arg(long, value_enum, default_value_t = KeyType::String)]
    key_type: KeyType,
    #[arg(long, default_value = "record-")]
    key_prefix: String,
    #[arg(long, default_value_t = 8)]
    key_width: usize,
    /// First valid INT64 key; the hit range is [start, start + records).
    #[arg(long, default_value_t = 0)]
    int64_key_start: i64,
    /// Projected fields for key reads. Omit for the complete document.
    #[arg(long, value_delimiter = ',')]
    fields: Vec<String>,
    #[arg(long, default_value = "category")]
    equality_field: String,
    #[arg(long, default_value = "group-")]
    equality_prefix: String,
    #[arg(long, default_value_t = 4)]
    equality_width: usize,
    #[arg(long, default_value_t = 1_000)]
    equality_cardinality: u64,
    #[arg(long, default_value = "score")]
    range_field: String,
    #[arg(long, default_value_t = 100)]
    range_width: i64,
    #[arg(long, default_value_t = 100)]
    limit: u32,
    /// Frozen profile ID from benchmarks/phase0/workloads.yaml.
    #[arg(long)]
    resource_profile: String,
    /// Exact tested server commit or immutable build identifier.
    #[arg(long)]
    server_commit: String,
    /// Optional local Linux server PID for /proc resource deltas.
    #[arg(long)]
    server_pid: Option<u32>,
    #[arg(long)]
    output: PathBuf,
}

#[derive(Clone, Copy, Debug)]
struct ScheduledOperation {
    sequence: u64,
    scheduled: Instant,
}

#[derive(Debug)]
struct WorkerResult {
    completed: u64,
    errors: u64,
    end_to_end: Histogram<u64>,
    service: Histogram<u64>,
    queue: Histogram<u64>,
}

#[derive(Debug, Serialize)]
struct Report {
    schema_version: u32,
    benchmark: &'static str,
    timestamp_epoch_seconds: u64,
    run_id: String,
    server: ServerIdentity,
    environment: Environment,
    resource_profile: String,
    workload: Workload,
    host_metrics: HostMetrics,
    result: ResultSummary,
}

#[derive(Debug, Serialize)]
struct ServerIdentity {
    product: &'static str,
    commit: String,
    endpoint: String,
}

#[derive(Debug, Serialize)]
struct Environment {
    operating_system: &'static str,
    architecture: &'static str,
    logical_cpus_visible: usize,
    performance_authority: &'static str,
}

#[derive(Debug, Serialize)]
struct Workload {
    operation: &'static str,
    load_model: &'static str,
    collection: String,
    records: u64,
    target_rps: Option<u64>,
    duration_seconds: u64,
    warmup_seconds: u64,
    workers: usize,
    channels: usize,
    queue_per_worker: usize,
    key_type: &'static str,
    int64_key_start: i64,
    projection_fields: Vec<String>,
    request_correlation: &'static str,
}

#[derive(Debug, Serialize)]
struct HostMetrics {
    capture: &'static str,
    server_process_id: Option<u32>,
    rss_bytes_before: Option<u64>,
    rss_bytes_after: Option<u64>,
    mapped_virtual_bytes_before: Option<u64>,
    mapped_virtual_bytes_after: Option<u64>,
    minor_page_faults_delta: Option<u64>,
    major_page_faults_delta: Option<u64>,
    cpu_ticks_delta: Option<u64>,
    user_cpu_ticks_delta: Option<u64>,
    system_cpu_ticks_delta: Option<u64>,
    disk_read_bytes_delta: Option<u64>,
    disk_write_bytes_delta: Option<u64>,
    network_receive_bytes_delta: Option<u64>,
    network_transmit_bytes_delta: Option<u64>,
    allocation_bytes_per_second: Option<u64>,
}

#[derive(Clone, Copy, Debug)]
struct ProcessSnapshot {
    rss_bytes: u64,
    mapped_virtual_bytes: u64,
    minor_page_faults: u64,
    major_page_faults: u64,
    user_cpu_ticks: u64,
    system_cpu_ticks: u64,
    disk_read_bytes: u64,
    disk_write_bytes: u64,
    network_receive_bytes: u64,
    network_transmit_bytes: u64,
}

#[derive(Debug, Serialize)]
struct ResultSummary {
    offered: u64,
    admitted: u64,
    completed: u64,
    errors: u64,
    rejected_arrivals: u64,
    achieved_completions_per_second: f64,
    end_to_end_latency_microseconds: Latency,
    service_latency_microseconds: Latency,
    scheduler_and_queue_delay_microseconds: Latency,
}

#[derive(Debug, Serialize)]
struct Latency {
    minimum: u64,
    p50: u64,
    p95: u64,
    p99: u64,
    p999: u64,
    maximum: u64,
}

#[derive(Debug, Error)]
enum LoadError {
    #[error(
        "duration-seconds, workers, channels, records, and cardinality must be positive; channels must not exceed workers; open-loop requires a positive target-rps and closed-loop does not accept one"
    )]
    InvalidArguments,
    #[error("the requested INT64 key range exceeds signed 64-bit bounds")]
    InvalidInt64KeyRange,
    #[error("invalid endpoint: {0}")]
    InvalidEndpoint(#[from] tonic::codegen::http::uri::InvalidUri),
    #[error("unable to connect to server: {0}")]
    Connect(#[from] tonic::transport::Error),
    #[error("worker task failed: {0}")]
    Join(#[from] tokio::task::JoinError),
    #[error("histogram merge failed: {0}")]
    Histogram(#[from] hdrhistogram::errors::AdditionError),
    #[error("unable to serialize result: {0}")]
    Json(#[from] serde_json::Error),
    #[error("unable to write result: {0}")]
    Io(#[from] std::io::Error),
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("open-loop load failed: {error}");
            ExitCode::from(1)
        }
    }
}

async fn run() -> Result<(), LoadError> {
    let arguments = Arguments::parse();
    validate_arguments(&arguments)?;
    let channels = connect_channels(&arguments.endpoint, arguments.channels).await?;
    let run_id = Uuid::new_v4().simple().to_string();
    if arguments.warmup_seconds > 0 {
        let _ = run_phase(&arguments, &run_id, &channels, arguments.warmup_seconds).await?;
    }
    let before = arguments.server_pid.and_then(read_linux_process_snapshot);
    let measured_started = Instant::now();
    let result = run_phase(&arguments, &run_id, &channels, arguments.duration_seconds).await?;
    let measured_seconds = measured_started.elapsed().as_secs_f64().max(f64::EPSILON);
    let after = arguments.server_pid.and_then(read_linux_process_snapshot);
    let report = Report {
        schema_version: 3,
        benchmark: "phase0-load-single-node",
        timestamp_epoch_seconds: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
        run_id,
        server: ServerIdentity {
            product: "srotara",
            commit: arguments.server_commit,
            endpoint: arguments.endpoint,
        },
        environment: Environment {
            operating_system: std::env::consts::OS,
            architecture: std::env::consts::ARCH,
            logical_cpus_visible: std::thread::available_parallelism()
                .map_or(1, std::num::NonZeroUsize::get),
            performance_authority: if cfg!(target_os = "linux") {
                "authoritative"
            } else {
                "functional-only"
            },
        },
        resource_profile: arguments.resource_profile,
        workload: Workload {
            operation: arguments.operation.name(),
            load_model: arguments.load_model.name(),
            collection: arguments.collection,
            records: arguments.records,
            target_rps: arguments.target_rps,
            duration_seconds: arguments.duration_seconds,
            warmup_seconds: arguments.warmup_seconds,
            workers: arguments.workers,
            channels: arguments.channels,
            queue_per_worker: arguments.queue_per_worker,
            key_type: arguments.key_type.name(),
            int64_key_start: arguments.int64_key_start,
            projection_fields: arguments.fields,
            request_correlation: "x-request-id: phase0-{run_id}-{sequence}",
        },
        host_metrics: host_metrics(arguments.server_pid, before, after),
        result: ResultSummary {
            offered: result.offered,
            admitted: result.admitted,
            completed: result.completed,
            errors: result.errors,
            rejected_arrivals: result.rejected,
            achieved_completions_per_second: result.completed as f64 / measured_seconds,
            end_to_end_latency_microseconds: latency(&result.end_to_end),
            service_latency_microseconds: latency(&result.service),
            scheduler_and_queue_delay_microseconds: latency(&result.queue),
        },
    };
    let json = serde_json::to_string_pretty(&report)?;
    println!("{json}");
    if let Some(parent) = arguments.output.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(arguments.output, format!("{json}\n"))?;
    Ok(())
}

fn validate_arguments(arguments: &Arguments) -> Result<(), LoadError> {
    if arguments.duration_seconds == 0
        || arguments.workers == 0
        || arguments.channels == 0
        || arguments.channels > arguments.workers
        || arguments.records == 0
        || arguments.equality_cardinality == 0
        || arguments.queue_per_worker == 0
        || arguments.range_width <= 0
        || match arguments.load_model {
            LoadModel::OpenLoop => arguments.target_rps.is_none_or(|value| value == 0),
            LoadModel::ClosedLoop => arguments.target_rps.is_some(),
        }
    {
        return Err(LoadError::InvalidArguments);
    }
    validate_int64_key_range(arguments)?;
    Ok(())
}

#[derive(Debug)]
struct PhaseResult {
    offered: u64,
    admitted: u64,
    completed: u64,
    errors: u64,
    rejected: u64,
    end_to_end: Histogram<u64>,
    service: Histogram<u64>,
    queue: Histogram<u64>,
}

async fn run_phase(
    arguments: &Arguments,
    run_id: &str,
    channels: &[Channel],
    duration_seconds: u64,
) -> Result<PhaseResult, LoadError> {
    match arguments.load_model {
        LoadModel::OpenLoop => {
            run_open_loop_phase(arguments, run_id, channels, duration_seconds).await
        }
        LoadModel::ClosedLoop => {
            run_closed_loop_phase(arguments, run_id, channels, duration_seconds).await
        }
    }
}

async fn run_open_loop_phase(
    arguments: &Arguments,
    run_id: &str,
    channels: &[Channel],
    duration_seconds: u64,
) -> Result<PhaseResult, LoadError> {
    let mut senders = Vec::with_capacity(arguments.workers);
    let mut workers = Vec::with_capacity(arguments.workers);
    for worker_index in 0..arguments.workers {
        let (sender, receiver) = mpsc::channel(arguments.queue_per_worker);
        senders.push(sender);
        workers.push(tokio::spawn(run_worker(
            arguments.clone(),
            run_id.to_owned(),
            channels[worker_index % channels.len()].clone(),
            receiver,
        )));
    }

    let target_rps = arguments.target_rps.unwrap_or(1);
    let offered = duration_seconds.saturating_mul(target_rps);
    let start = Instant::now();
    let interval_nanos = 1_000_000_000_f64 / target_rps as f64;
    let mut admitted = 0_u64;
    let mut rejected = 0_u64;
    for sequence in 0..offered {
        let offset = Duration::from_nanos((sequence as f64 * interval_nanos) as u64);
        let scheduled = start + offset;
        sleep_until(scheduled).await;
        let worker = usize::try_from(sequence % arguments.workers as u64).unwrap_or(0);
        match senders[worker].try_send(ScheduledOperation {
            sequence,
            scheduled,
        }) {
            Ok(()) => admitted = admitted.saturating_add(1),
            Err(_) => rejected = rejected.saturating_add(1),
        }
    }
    drop(senders);

    let mut end_to_end = histogram();
    let mut service = histogram();
    let mut queue = histogram();
    let mut completed = 0_u64;
    let mut errors = 0_u64;
    for worker in workers {
        let result = worker.await?;
        completed = completed.saturating_add(result.completed);
        errors = errors.saturating_add(result.errors);
        end_to_end.add(&result.end_to_end)?;
        service.add(&result.service)?;
        queue.add(&result.queue)?;
    }
    Ok(PhaseResult {
        offered,
        admitted,
        completed,
        errors,
        rejected,
        end_to_end,
        service,
        queue,
    })
}

async fn run_closed_loop_phase(
    arguments: &Arguments,
    run_id: &str,
    channels: &[Channel],
    duration_seconds: u64,
) -> Result<PhaseResult, LoadError> {
    let barrier = std::sync::Arc::new(Barrier::new(arguments.workers + 1));
    let mut workers = Vec::with_capacity(arguments.workers);
    for worker_index in 0..arguments.workers {
        workers.push(tokio::spawn(run_closed_loop_worker(
            arguments.clone(),
            run_id.to_owned(),
            channels[worker_index % channels.len()].clone(),
            std::sync::Arc::clone(&barrier),
            duration_seconds,
            u64::try_from(worker_index).unwrap_or(0),
        )));
    }
    barrier.wait().await;

    let mut end_to_end = histogram();
    let mut service = histogram();
    let mut completed = 0_u64;
    let mut errors = 0_u64;
    for worker in workers {
        let result = worker.await?;
        completed = completed.saturating_add(result.completed);
        errors = errors.saturating_add(result.errors);
        end_to_end.add(&result.end_to_end)?;
        service.add(&result.service)?;
    }
    Ok(PhaseResult {
        offered: completed,
        admitted: completed,
        completed,
        errors,
        rejected: 0,
        end_to_end,
        service,
        queue: histogram(),
    })
}

async fn run_closed_loop_worker(
    arguments: Arguments,
    run_id: String,
    channel: Channel,
    barrier: std::sync::Arc<Barrier>,
    duration_seconds: u64,
    worker_index: u64,
) -> WorkerResult {
    let mut documents = DocumentServiceClient::new(channel.clone());
    let mut queries = QueryServiceClient::new(channel);
    let mut result = WorkerResult {
        completed: 0,
        errors: 0,
        end_to_end: histogram(),
        service: histogram(),
        queue: histogram(),
    };
    barrier.wait().await;
    let deadline = Instant::now() + Duration::from_secs(duration_seconds);
    let sequence_stride = u64::try_from(arguments.workers).unwrap_or(1).max(1);
    let mut sequence = worker_index;
    while Instant::now() < deadline {
        let started = Instant::now();
        let succeeded =
            execute_operation(&arguments, &run_id, sequence, &mut documents, &mut queries).await;
        let elapsed_us = duration_us(started.elapsed()).max(1);
        let _ = result.service.record(elapsed_us);
        let _ = result.end_to_end.record(elapsed_us);
        result.completed = result.completed.saturating_add(1);
        if !succeeded {
            result.errors = result.errors.saturating_add(1);
        }
        sequence = sequence.saturating_add(sequence_stride);
    }
    result
}

async fn run_worker(
    arguments: Arguments,
    run_id: String,
    channel: Channel,
    mut receiver: mpsc::Receiver<ScheduledOperation>,
) -> WorkerResult {
    let mut documents = DocumentServiceClient::new(channel.clone());
    let mut queries = QueryServiceClient::new(channel);
    let mut result = WorkerResult {
        completed: 0,
        errors: 0,
        end_to_end: histogram(),
        service: histogram(),
        queue: histogram(),
    };
    while let Some(job) = receiver.recv().await {
        let started = Instant::now();
        let queue_us = duration_us(started.saturating_duration_since(job.scheduled));
        let succeeded = execute_operation(
            &arguments,
            &run_id,
            job.sequence,
            &mut documents,
            &mut queries,
        )
        .await;
        let finished = Instant::now();
        let _ = result.queue.record(queue_us.max(1));
        let _ = result
            .service
            .record(duration_us(finished.saturating_duration_since(started)).max(1));
        let _ = result
            .end_to_end
            .record(duration_us(finished.saturating_duration_since(job.scheduled)).max(1));
        result.completed = result.completed.saturating_add(1);
        if !succeeded {
            result.errors = result.errors.saturating_add(1);
        }
    }
    result
}

async fn execute_operation(
    arguments: &Arguments,
    run_id: &str,
    sequence: u64,
    documents: &mut DocumentServiceClient<Channel>,
    queries: &mut QueryServiceClient<Channel>,
) -> bool {
    let request_id = format!("phase0-{run_id}-{sequence}");
    match arguments.operation {
        Operation::KeyHit | Operation::KeyMiss => {
            let key_index = if matches!(arguments.operation, Operation::KeyHit) {
                sequence % arguments.records
            } else {
                arguments
                    .records
                    .saturating_add(sequence % arguments.records)
            };
            let Some(key) = primary_key(arguments, key_index) else {
                return false;
            };
            let request = api::GetDocumentRequest {
                collection: arguments.collection.clone(),
                key: Some(key),
                fields: arguments.fields.clone(),
                include_metadata: false,
                response_format: api::DocumentResponseFormat::Typed.into(),
            };
            send_document(
                documents,
                request,
                &request_id,
                matches!(arguments.operation, Operation::KeyMiss),
            )
            .await
        }
        Operation::StringEquality => {
            let residue = sequence % arguments.equality_cardinality;
            let value = format!(
                "{}{:0width$}",
                arguments.equality_prefix,
                residue,
                width = arguments.equality_width
            );
            let expression = api::QueryExpression {
                node: Some(api::query_expression::Node::Equals(
                    api::EqualityPredicate {
                        field: arguments.equality_field.clone(),
                        value: Some(api::FieldValue {
                            kind: Some(api::field_value::Kind::StringValue(value)),
                        }),
                    },
                )),
            };
            let expected = if residue >= arguments.records {
                0
            } else {
                1 + (arguments.records - 1 - residue) / arguments.equality_cardinality
            };
            send_query(
                queries,
                arguments,
                expression,
                usize::try_from(expected.min(u64::from(arguments.limit))).unwrap_or(0),
                &request_id,
            )
            .await
        }
        Operation::NumericRange => {
            let lower = i64::try_from(sequence % arguments.records).unwrap_or(i64::MAX);
            let upper = lower.saturating_add(arguments.range_width.saturating_sub(1));
            let expression = api::QueryExpression {
                node: Some(api::query_expression::Node::Range(api::RangePredicate {
                    field: arguments.range_field.clone(),
                    lower: Some(api::QueryBound {
                        value: Some(api::FieldValue {
                            kind: Some(api::field_value::Kind::Int64Value(lower)),
                        }),
                        inclusive: true,
                    }),
                    upper: Some(api::QueryBound {
                        value: Some(api::FieldValue {
                            kind: Some(api::field_value::Kind::Int64Value(upper)),
                        }),
                        inclusive: true,
                    }),
                })),
            };
            let available = i64::try_from(arguments.records)
                .unwrap_or(i64::MAX)
                .saturating_sub(lower)
                .max(0);
            let expected = available
                .min(arguments.range_width)
                .min(i64::from(arguments.limit));
            send_query(
                queries,
                arguments,
                expression,
                usize::try_from(expected).unwrap_or(0),
                &request_id,
            )
            .await
        }
    }
}

async fn connect_channels(endpoint: &str, count: usize) -> Result<Vec<Channel>, LoadError> {
    let endpoint = Endpoint::from_shared(endpoint.to_owned())?;
    let mut pending = tokio::task::JoinSet::new();
    for _ in 0..count {
        let endpoint = endpoint.clone();
        pending.spawn(async move { endpoint.connect().await });
    }
    let mut channels = Vec::with_capacity(count);
    while let Some(result) = pending.join_next().await {
        channels.push(result??);
    }
    Ok(channels)
}

fn validate_int64_key_range(arguments: &Arguments) -> Result<(), LoadError> {
    if !matches!(arguments.key_type, KeyType::Int64)
        || !matches!(arguments.operation, Operation::KeyHit | Operation::KeyMiss)
    {
        return Ok(());
    }
    let largest_offset = if matches!(arguments.operation, Operation::KeyHit) {
        arguments.records.saturating_sub(1)
    } else {
        arguments.records.saturating_mul(2).saturating_sub(1)
    };
    i128::from(arguments.int64_key_start)
        .checked_add(i128::from(largest_offset))
        .filter(|value| *value <= i128::from(i64::MAX))
        .ok_or(LoadError::InvalidInt64KeyRange)?;
    Ok(())
}

fn primary_key(arguments: &Arguments, key_index: u64) -> Option<api::PrimaryKey> {
    let value = match arguments.key_type {
        KeyType::String => api::primary_key::Value::StringValue(format!(
            "{}{:0width$}",
            arguments.key_prefix,
            key_index,
            width = arguments.key_width
        )),
        KeyType::Int64 => {
            let value = i128::from(arguments.int64_key_start).checked_add(i128::from(key_index))?;
            api::primary_key::Value::Int64Value(i64::try_from(value).ok()?)
        }
    };
    Some(api::PrimaryKey { value: Some(value) })
}

async fn send_document(
    client: &mut DocumentServiceClient<Channel>,
    body: api::GetDocumentRequest,
    request_id: &str,
    expect_not_found: bool,
) -> bool {
    let mut request = Request::new(body);
    if let Ok(value) = MetadataValue::try_from(request_id) {
        request.metadata_mut().insert("x-request-id", value);
    }
    match client.get_document(request).await {
        Ok(_) => !expect_not_found,
        Err(status) => expect_not_found && status.code() == tonic::Code::NotFound,
    }
}

#[allow(deprecated)]
async fn send_query(
    client: &mut QueryServiceClient<Channel>,
    arguments: &Arguments,
    expression: api::QueryExpression,
    expected_documents: usize,
    request_id: &str,
) -> bool {
    let mut request = Request::new(api::ExecuteQueryRequest {
        collection: arguments.collection.clone(),
        query: Vec::new(),
        expression: Some(expression),
        fields: Vec::new(),
        limit: arguments.limit,
        explain: false,
        cursor: String::new(),
        custom_predicate: None,
        consistency: api::ConsistencyLevel::Unspecified.into(),
        partial_result_policy: api::PartialResultPolicy::Unspecified.into(),
        topology_epoch: 0,
        response_format: api::DocumentResponseFormat::Typed.into(),
    });
    if let Ok(value) = MetadataValue::try_from(request_id) {
        request.metadata_mut().insert("x-request-id", value);
    }
    client
        .execute_query(request)
        .await
        .is_ok_and(|response| response.into_inner().typed_documents.len() == expected_documents)
}

fn histogram() -> Histogram<u64> {
    Histogram::new_with_bounds(1, MAX_LATENCY_MICROSECONDS, 3)
        .expect("constant histogram bounds are valid")
}

fn duration_us(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

fn latency(histogram: &Histogram<u64>) -> Latency {
    Latency {
        minimum: histogram.min(),
        p50: histogram.value_at_quantile(0.50),
        p95: histogram.value_at_quantile(0.95),
        p99: histogram.value_at_quantile(0.99),
        p999: histogram.value_at_quantile(0.999),
        maximum: histogram.max(),
    }
}

fn host_metrics(
    process_id: Option<u32>,
    before: Option<ProcessSnapshot>,
    after: Option<ProcessSnapshot>,
) -> HostMetrics {
    let captured = before.zip(after);
    HostMetrics {
        capture: if captured.is_some() {
            "linux-procfs"
        } else {
            "not-captured"
        },
        server_process_id: process_id,
        rss_bytes_before: before.map(|value| value.rss_bytes),
        rss_bytes_after: after.map(|value| value.rss_bytes),
        mapped_virtual_bytes_before: before.map(|value| value.mapped_virtual_bytes),
        mapped_virtual_bytes_after: after.map(|value| value.mapped_virtual_bytes),
        minor_page_faults_delta: captured.map(|(start, end)| {
            end.minor_page_faults
                .saturating_sub(start.minor_page_faults)
        }),
        major_page_faults_delta: captured.map(|(start, end)| {
            end.major_page_faults
                .saturating_sub(start.major_page_faults)
        }),
        cpu_ticks_delta: captured.map(|(start, end)| {
            end.user_cpu_ticks
                .saturating_add(end.system_cpu_ticks)
                .saturating_sub(start.user_cpu_ticks.saturating_add(start.system_cpu_ticks))
        }),
        user_cpu_ticks_delta: captured
            .map(|(start, end)| end.user_cpu_ticks.saturating_sub(start.user_cpu_ticks)),
        system_cpu_ticks_delta: captured
            .map(|(start, end)| end.system_cpu_ticks.saturating_sub(start.system_cpu_ticks)),
        disk_read_bytes_delta: captured
            .map(|(start, end)| end.disk_read_bytes.saturating_sub(start.disk_read_bytes)),
        disk_write_bytes_delta: captured
            .map(|(start, end)| end.disk_write_bytes.saturating_sub(start.disk_write_bytes)),
        network_receive_bytes_delta: captured.map(|(start, end)| {
            end.network_receive_bytes
                .saturating_sub(start.network_receive_bytes)
        }),
        network_transmit_bytes_delta: captured.map(|(start, end)| {
            end.network_transmit_bytes
                .saturating_sub(start.network_transmit_bytes)
        }),
        allocation_bytes_per_second: None,
    }
}

fn read_linux_process_snapshot(process_id: u32) -> Option<ProcessSnapshot> {
    if !cfg!(target_os = "linux") {
        return None;
    }
    let root = PathBuf::from(format!("/proc/{process_id}"));
    let status = fs::read_to_string(root.join("status")).ok()?;
    let stat = fs::read_to_string(root.join("stat")).ok()?;
    let io = fs::read_to_string(root.join("io")).ok()?;
    let maps = fs::read_to_string(root.join("maps")).ok()?;
    let network = fs::read_to_string(root.join("net/dev")).ok()?;
    let rss_bytes = status
        .lines()
        .find_map(|line| line.strip_prefix("VmRSS:"))
        .and_then(|value| value.split_whitespace().next())
        .and_then(|value| value.parse::<u64>().ok())?
        .saturating_mul(1_024);
    let stat_tail = stat.rsplit_once(')')?.1;
    let fields = stat_tail.split_whitespace().collect::<Vec<_>>();
    let number = |index: usize| fields.get(index)?.parse::<u64>().ok();
    let minor_page_faults = number(7)?;
    let major_page_faults = number(9)?;
    let user_cpu_ticks = number(11)?;
    let system_cpu_ticks = number(12)?;
    let io_value = |name: &str| {
        io.lines()
            .find_map(|line| line.strip_prefix(name))
            .and_then(|value| value.trim().parse::<u64>().ok())
    };
    let mapped_virtual_bytes = maps.lines().try_fold(0_u64, |total, line| {
        let range = line.split_whitespace().next()?;
        let (start, end) = range.split_once('-')?;
        let start = u64::from_str_radix(start, 16).ok()?;
        let end = u64::from_str_radix(end, 16).ok()?;
        Some(total.saturating_add(end.saturating_sub(start)))
    })?;
    let (network_receive_bytes, network_transmit_bytes) =
        network
            .lines()
            .skip(2)
            .try_fold((0_u64, 0_u64), |(receive, transmit), line| {
                let (_, counters) = line.split_once(':')?;
                let counters = counters.split_whitespace().collect::<Vec<_>>();
                let received = counters.first()?.parse::<u64>().ok()?;
                let transmitted = counters.get(8)?.parse::<u64>().ok()?;
                Some((
                    receive.saturating_add(received),
                    transmit.saturating_add(transmitted),
                ))
            })?;
    Some(ProcessSnapshot {
        rss_bytes,
        mapped_virtual_bytes,
        minor_page_faults,
        major_page_faults,
        user_cpu_ticks,
        system_cpu_ticks,
        disk_read_bytes: io_value("read_bytes:")?,
        disk_write_bytes: io_value("write_bytes:")?,
        network_receive_bytes,
        network_transmit_bytes,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn arguments(extra: &[&str]) -> Arguments {
        let mut values = vec![
            "open-loop-load",
            "--endpoint",
            "http://127.0.0.1:7777",
            "--collection",
            "Items",
            "--operation",
            "key-hit",
            "--duration-seconds",
            "1",
            "--workers",
            "4",
            "--channels",
            "2",
            "--records",
            "100",
            "--resource-profile",
            "linux-4cpu-16gb",
            "--server-commit",
            "test",
            "--output",
            "result.json",
        ];
        values.extend_from_slice(extra);
        Arguments::try_parse_from(values).expect("arguments parse")
    }

    #[test]
    fn valid_open_and_closed_loop_shapes_are_accepted() {
        let open = arguments(&["--target-rps", "1000", "--key-type", "int64"]);
        validate_arguments(&open).expect("open-loop arguments");

        let closed = arguments(&["--load-model", "closed-loop", "--key-type", "int64"]);
        validate_arguments(&closed).expect("closed-loop arguments");
    }

    #[test]
    fn invalid_connection_and_load_model_shapes_are_rejected() {
        let mut excessive_channels = arguments(&["--target-rps", "1000"]);
        excessive_channels.workers = 2;
        excessive_channels.channels = 3;
        assert!(matches!(
            validate_arguments(&excessive_channels),
            Err(LoadError::InvalidArguments)
        ));

        let closed_with_rate = arguments(&["--load-model", "closed-loop", "--target-rps", "1000"]);
        assert!(matches!(
            validate_arguments(&closed_with_rate),
            Err(LoadError::InvalidArguments)
        ));
    }

    #[test]
    fn overflowing_integer_key_range_is_rejected() {
        let overflow = arguments(&[
            "--target-rps",
            "1000",
            "--key-type",
            "int64",
            "--int64-key-start",
            "9223372036854775807",
        ]);
        assert!(matches!(
            validate_arguments(&overflow),
            Err(LoadError::InvalidInt64KeyRange)
        ));
    }
}
