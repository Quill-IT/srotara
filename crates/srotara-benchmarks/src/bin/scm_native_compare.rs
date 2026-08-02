use std::env;
use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use clap::{Parser, ValueEnum};
use hdrhistogram::Histogram;
use serde::Serialize;
use srotara_api::v1 as api;
use srotara_api::v1::document_service_client::DocumentServiceClient;
use srotara_api::v1::query_service_client::QueryServiceClient;
use thiserror::Error;
use tokio::sync::Barrier;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;
use tokio_postgres::{Client, NoTls, Statement};
use tonic::transport::{Channel, Endpoint};
use uuid::Uuid;

const MAX_LATENCY_MICROSECONDS: u64 = 60_000_000;
const RANGE_WIDTH: i64 = 100;

#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
enum BackendSelection {
    Both,
    Srotara,
    Postgresql,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, ValueEnum)]
#[serde(rename_all = "kebab-case")]
enum Workload {
    ItemKey,
    ItemString,
    ItemRange,
    PlanningScreen,
}

impl Workload {
    const fn name(self) -> &'static str {
        match self {
            Self::ItemKey => "item-key",
            Self::ItemString => "item-string",
            Self::ItemRange => "item-range",
            Self::PlanningScreen => "planning-screen",
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "kebab-case")]
enum Path {
    Srotara,
    SrotaraBatch,
    Postgresql,
    PostgresqlSequential,
    PostgresqlSetBased,
}

impl Path {
    const fn name(self) -> &'static str {
        match self {
            Self::Srotara => "srotara",
            Self::SrotaraBatch => "srotara-batch",
            Self::Postgresql => "postgresql",
            Self::PostgresqlSequential => "postgresql-sequential",
            Self::PostgresqlSetBased => "postgresql-set-based",
        }
    }

    const fn is_srotara(self) -> bool {
        matches!(self, Self::Srotara | Self::SrotaraBatch)
    }
}

#[derive(Clone, Debug, Parser)]
#[command(name = "scm-native-compare")]
struct Arguments {
    /// Srotara gRPC endpoint, for example http://127.0.0.1:7777.
    #[arg(long)]
    srotara_endpoint: String,
    /// PostgreSQL connection string. Prefer SROTARA_SCM_POSTGRES_DSN to keep secrets off argv.
    #[arg(long)]
    postgres_dsn: Option<String>,
    #[arg(long, value_enum, default_value_t = BackendSelection::Both)]
    backend: BackendSelection,
    #[arg(
        long,
        value_enum,
        value_delimiter = ',',
        default_value = "item-key,item-string,item-range,planning-screen"
    )]
    workloads: Vec<Workload>,
    #[arg(long, default_value_t = 100_000)]
    records: u64,
    #[arg(long, default_value_t = 16)]
    workers: usize,
    #[arg(long, default_value_t = 5)]
    duration_seconds: u64,
    #[arg(long, default_value_t = 2)]
    warmup_seconds: u64,
    #[arg(long, default_value_t = 5)]
    repetitions: u32,
    #[arg(long, default_value_t = 256)]
    batch_size: usize,
    #[arg(long, default_value = "workspace")]
    server_commit: String,
    #[arg(long, default_value = "windows-4cpu-16gb")]
    resource_profile: String,
    #[arg(long)]
    output: PathBuf,
}

#[derive(Debug, Error)]
enum CompareError {
    #[error(
        "records, workers, duration, repetitions, and batch size must be positive; workers must be at most 64; batch size must be at most 1024 and no larger than records"
    )]
    InvalidArguments,
    #[error(
        "PostgreSQL was selected but no --postgres-dsn or SROTARA_SCM_POSTGRES_DSN was provided"
    )]
    MissingPostgresDsn,
    #[error("invalid Srotara endpoint: {0}")]
    InvalidEndpoint(#[from] tonic::codegen::http::uri::InvalidUri),
    #[error("unable to connect to Srotara: {0}")]
    SrotaraConnect(#[from] tonic::transport::Error),
    #[error("PostgreSQL operation failed: {0}")]
    Postgres(#[from] tokio_postgres::Error),
    #[error("worker task failed: {0}")]
    Join(#[from] tokio::task::JoinError),
    #[error("histogram merge failed: {0}")]
    Histogram(#[from] hdrhistogram::errors::AdditionError),
    #[error("warmup correctness check failed for {path} {workload}")]
    WarmupCorrectness {
        path: &'static str,
        workload: &'static str,
    },
    #[error("unable to serialize the report: {0}")]
    Serialize(serde_json::Error),
    #[error("unable to write the report: {0}")]
    Io(#[from] std::io::Error),
}

#[derive(Debug)]
struct WorkerResult {
    completed: u64,
    logical_lookups: u64,
    warmup_errors: u64,
    errors: u64,
    latency: Histogram<u64>,
}

#[derive(Debug, Serialize)]
struct Report {
    schema_version: u32,
    benchmark: &'static str,
    run_id: String,
    timestamp_epoch_seconds: u64,
    status: &'static str,
    environment: Environment,
    dataset: Dataset,
    method: Method,
    endpoints: Endpoints,
    measurements: Vec<Measurement>,
    summaries: Vec<Summary>,
}

#[derive(Debug, Serialize)]
struct Environment {
    operating_system: &'static str,
    architecture: &'static str,
    logical_cpus_visible: usize,
    performance_authority: &'static str,
    resource_profile: String,
}

#[derive(Debug, Serialize)]
struct Dataset {
    version: &'static str,
    item_records: u64,
    item_collection: &'static str,
    postgres_relation: &'static str,
    deterministic_seed: u64,
}

#[derive(Debug, Serialize)]
struct Method {
    load_model: &'static str,
    workers: usize,
    srotara_channels: usize,
    postgres_connections: usize,
    duration_seconds: u64,
    warmup_seconds: u64,
    repetitions: u32,
    batch_size: usize,
    projection_fields: [&'static str; 1],
    srotara_response_format: &'static str,
    correctness: &'static str,
    connection_setup_timed: bool,
    response_decoding_timed: bool,
    srotara_server_constraints: &'static str,
    postgresql_server_constraints: &'static str,
    comparison_scope: &'static str,
}

#[derive(Debug, Serialize)]
struct Endpoints {
    srotara: String,
    srotara_server_commit: String,
    postgresql: Option<String>,
}

#[derive(Debug, Serialize)]
struct Measurement {
    workload: &'static str,
    path: &'static str,
    repetition: u32,
    operations: u64,
    logical_lookups: u64,
    operations_per_second: f64,
    logical_lookups_per_second: f64,
    errors: u64,
    latency_microseconds: Latency,
}

#[derive(Debug, Serialize)]
struct Summary {
    workload: &'static str,
    path: &'static str,
    repetitions: usize,
    median_operations_per_second: f64,
    minimum_operations_per_second: f64,
    maximum_operations_per_second: f64,
    median_logical_lookups_per_second: f64,
    median_latency_microseconds: Latency,
    total_errors: u64,
}

#[derive(Clone, Copy, Debug, Serialize)]
struct Latency {
    minimum: u64,
    p50: u64,
    p95: u64,
    p99: u64,
    p999: u64,
    maximum: u64,
}

#[derive(Debug)]
struct PostgresWorker {
    client: Client,
    key: Statement,
    string: Statement,
    range: Statement,
    set_based: Statement,
}

#[tokio::main]
async fn main() -> ExitCode {
    match run().await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("native SCM comparison failed: {error}");
            ExitCode::from(1)
        }
    }
}

async fn run() -> Result<(), CompareError> {
    let arguments = Arguments::parse();
    validate_arguments(&arguments)?;
    let postgres_dsn = postgres_dsn(&arguments)?;
    let paths = selected_paths(&arguments);
    let mut measurements = Vec::new();

    for workload in &arguments.workloads {
        for repetition in 1..=arguments.repetitions {
            let mut repetition_paths = paths
                .iter()
                .copied()
                .filter(|path| path_supports(*path, *workload))
                .collect::<Vec<_>>();
            if repetition % 2 == 0 {
                repetition_paths.reverse();
            }
            for path in repetition_paths {
                let measurement = if path.is_srotara() {
                    measure_srotara(&arguments, *workload, path, repetition).await?
                } else {
                    measure_postgres(
                        &arguments,
                        postgres_dsn
                            .as_deref()
                            .ok_or(CompareError::MissingPostgresDsn)?,
                        *workload,
                        path,
                        repetition,
                    )
                    .await?
                };
                println!(
                    "{} {} repetition {}: {:.0} operations/s, p99={}us, errors={}",
                    measurement.workload,
                    measurement.path,
                    measurement.repetition,
                    measurement.operations_per_second,
                    measurement.latency_microseconds.p99,
                    measurement.errors
                );
                measurements.push(measurement);
            }
        }
    }

    let report = Report {
        schema_version: 1,
        benchmark: "scm-native-postgresql-srotara-comparison",
        run_id: Uuid::new_v4().simple().to_string(),
        timestamp_epoch_seconds: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
        status: "complete",
        environment: Environment {
            operating_system: env::consts::OS,
            architecture: env::consts::ARCH,
            logical_cpus_visible: std::thread::available_parallelism()
                .map_or(1, std::num::NonZeroUsize::get),
            performance_authority: if cfg!(target_os = "linux") {
                "authoritative"
            } else {
                "functional-only"
            },
            resource_profile: arguments.resource_profile.clone(),
        },
        dataset: Dataset {
            version: "scm-reference-v4-warm-unique-string",
            item_records: arguments.records,
            item_collection: "SCMItemMember",
            postgres_relation: "srotara_scm.item_member",
            deterministic_seed: 20_260_801,
        },
        method: Method {
            load_model: "closed-loop-one-outstanding-request-per-worker",
            workers: arguments.workers,
            srotara_channels: arguments.workers,
            postgres_connections: arguments.workers,
            duration_seconds: arguments.duration_seconds,
            warmup_seconds: arguments.warmup_seconds,
            repetitions: arguments.repetitions,
            batch_size: arguments.batch_size,
            projection_fields: ["item_id"],
            srotara_response_format: "typed-protobuf",
            correctness: "every timed response decoded and checked against deterministic expectations",
            connection_setup_timed: false,
            response_decoding_timed: true,
            srotara_server_constraints: "provided orchestrator: four Tokio workers, CPU affinity 0-3, 16 GiB process limit; standalone callers must verify",
            postgresql_server_constraints: "host service defaults; this client does not change PostgreSQL CPU or memory limits",
            comparison_scope: "matched native application paths; server resource envelopes are recorded but not equalized",
        },
        endpoints: Endpoints {
            srotara: arguments.srotara_endpoint.clone(),
            srotara_server_commit: arguments.server_commit.clone(),
            postgresql: postgres_dsn.as_deref().map(redact_postgres_dsn),
        },
        summaries: summaries(&measurements),
        measurements,
    };
    let encoded = serde_json::to_string_pretty(&report).map_err(CompareError::Serialize)?;
    if let Some(parent) = arguments.output.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(&arguments.output, format!("{encoded}\n"))?;
    println!("wrote {}", arguments.output.display());
    Ok(())
}

fn validate_arguments(arguments: &Arguments) -> Result<(), CompareError> {
    if arguments.records == 0
        || arguments.workers == 0
        || arguments.workers > 64
        || arguments.duration_seconds == 0
        || arguments.repetitions == 0
        || arguments.batch_size == 0
        || arguments.batch_size > 1_024
        || u64::try_from(arguments.batch_size).unwrap_or(u64::MAX) > arguments.records
        || arguments.workloads.is_empty()
    {
        return Err(CompareError::InvalidArguments);
    }
    Ok(())
}

fn postgres_dsn(arguments: &Arguments) -> Result<Option<String>, CompareError> {
    let dsn = arguments
        .postgres_dsn
        .clone()
        .or_else(|| env::var("SROTARA_SCM_POSTGRES_DSN").ok());
    if matches!(
        arguments.backend,
        BackendSelection::Both | BackendSelection::Postgresql
    ) && dsn.is_none()
    {
        return Err(CompareError::MissingPostgresDsn);
    }
    Ok(dsn)
}

fn selected_paths(arguments: &Arguments) -> Vec<Path> {
    let mut paths = Vec::new();
    if matches!(
        arguments.backend,
        BackendSelection::Both | BackendSelection::Srotara
    ) {
        paths.extend([Path::Srotara, Path::SrotaraBatch]);
    }
    if matches!(
        arguments.backend,
        BackendSelection::Both | BackendSelection::Postgresql
    ) {
        paths.extend([
            Path::Postgresql,
            Path::PostgresqlSequential,
            Path::PostgresqlSetBased,
        ]);
    }
    paths
}

const fn path_supports(path: Path, workload: Workload) -> bool {
    match workload {
        Workload::PlanningScreen => matches!(
            path,
            Path::SrotaraBatch | Path::PostgresqlSequential | Path::PostgresqlSetBased
        ),
        Workload::ItemKey | Workload::ItemString | Workload::ItemRange => {
            matches!(path, Path::Srotara | Path::Postgresql)
        }
    }
}

async fn measure_srotara(
    arguments: &Arguments,
    workload: Workload,
    path: Path,
    repetition: u32,
) -> Result<Measurement, CompareError> {
    let channels = connect_channels(&arguments.srotara_endpoint, arguments.workers).await?;
    let barrier = Arc::new(Barrier::new(arguments.workers + 1));
    let mut tasks = Vec::with_capacity(arguments.workers);
    for (worker_index, channel) in channels.into_iter().enumerate() {
        let arguments = arguments.clone();
        let barrier = Arc::clone(&barrier);
        tasks.push(tokio::spawn(async move {
            run_srotara_worker(arguments, workload, path, worker_index, channel, barrier).await
        }));
    }
    barrier.wait().await;
    let result = merge_workers(tasks).await?;
    if result.warmup_errors > 0 {
        return Err(CompareError::WarmupCorrectness {
            path: path.name(),
            workload: workload.name(),
        });
    }
    Ok(measurement(arguments, workload, path, repetition, result))
}

async fn run_srotara_worker(
    arguments: Arguments,
    workload: Workload,
    path: Path,
    worker_index: usize,
    channel: Channel,
    barrier: Arc<Barrier>,
) -> WorkerResult {
    let mut documents = DocumentServiceClient::new(channel.clone());
    let mut queries = QueryServiceClient::new(channel);
    let stride = u64::try_from(arguments.workers).unwrap_or(1).max(1);
    let mut sequence = u64::try_from(worker_index).unwrap_or(0);
    let warmup_deadline = Instant::now() + Duration::from_secs(arguments.warmup_seconds);
    let mut warmup_errors = 0_u64;
    while Instant::now() < warmup_deadline {
        if !srotara_operation(
            &arguments,
            workload,
            path,
            sequence,
            &mut documents,
            &mut queries,
        )
        .await
        {
            warmup_errors = warmup_errors.saturating_add(1);
        }
        sequence = sequence.saturating_add(stride);
    }
    barrier.wait().await;
    let deadline = Instant::now() + Duration::from_secs(arguments.duration_seconds);
    let mut result = empty_worker_result();
    result.warmup_errors = warmup_errors;
    while Instant::now() < deadline {
        let started = Instant::now();
        let succeeded = srotara_operation(
            &arguments,
            workload,
            path,
            sequence,
            &mut documents,
            &mut queries,
        )
        .await;
        let _ = result.latency.record(duration_us(started.elapsed()).max(1));
        result.completed = result.completed.saturating_add(1);
        result.logical_lookups = result
            .logical_lookups
            .saturating_add(logical_lookups(&arguments, workload));
        if !succeeded {
            result.errors = result.errors.saturating_add(1);
        }
        sequence = sequence.saturating_add(stride);
    }
    result
}

async fn srotara_operation(
    arguments: &Arguments,
    workload: Workload,
    path: Path,
    sequence: u64,
    documents: &mut DocumentServiceClient<Channel>,
    queries: &mut QueryServiceClient<Channel>,
) -> bool {
    let item_id = deterministic_item(sequence, arguments.records);
    match (workload, path) {
        (Workload::ItemKey, Path::Srotara) => {
            let request = api::GetDocumentRequest {
                collection: "SCMItemMember".to_owned(),
                key: Some(int64_key(item_id)),
                fields: vec!["item_id".to_owned()],
                include_metadata: false,
                response_format: api::DocumentResponseFormat::Typed.into(),
            };
            documents
                .get_document(request)
                .await
                .ok()
                .and_then(|response| typed_item_id(response.into_inner().typed_document))
                == i64::try_from(item_id).ok()
        }
        (Workload::ItemString, Path::Srotara) => {
            let request = query_request(
                api::QueryExpression {
                    node: Some(api::query_expression::Node::Equals(
                        api::EqualityPredicate {
                            field: "item_code".to_owned(),
                            value: Some(api::FieldValue {
                                kind: Some(api::field_value::Kind::StringValue(format!(
                                    "ITEM-{item_id:010}"
                                ))),
                            }),
                        },
                    )),
                },
                1,
            );
            query_ids(queries.execute_query(request).await)
                .is_some_and(|ids| ids.as_slice() == [i64::try_from(item_id).unwrap_or(i64::MIN)])
        }
        (Workload::ItemRange, Path::Srotara) => {
            let lower = range_lower(item_id, arguments.records);
            let upper = lower.saturating_add(RANGE_WIDTH - 1);
            let request = query_request(
                api::QueryExpression {
                    node: Some(api::query_expression::Node::Range(api::RangePredicate {
                        field: "assortment_rank".to_owned(),
                        lower: Some(bound(lower)),
                        upper: Some(bound(upper)),
                    })),
                },
                u32::try_from(RANGE_WIDTH).unwrap_or(100),
            );
            query_ids(queries.execute_query(request).await).is_some_and(|mut ids| {
                ids.sort_unstable();
                ids.len() == usize::try_from(RANGE_WIDTH).unwrap_or(100)
                    && ids.first() == Some(&lower)
                    && ids.last() == Some(&upper)
            })
        }
        (Workload::PlanningScreen, Path::SrotaraBatch) => {
            let expected = screen_item_ids(sequence, arguments.records, arguments.batch_size);
            let items = expected
                .iter()
                .enumerate()
                .map(|(index, item_id)| api::BatchGetDocumentItem {
                    item_id: format!("item-{index}"),
                    key: Some(int64_key_i64(*item_id)),
                })
                .collect();
            let request = api::BatchGetDocumentsRequest {
                collection: "SCMItemMember".to_owned(),
                items,
                fields: vec!["item_id".to_owned()],
                include_metadata: false,
                response_format: api::DocumentResponseFormat::Typed.into(),
            };
            documents
                .batch_get_documents(request)
                .await
                .ok()
                .is_some_and(|response| {
                    let mut actual = response
                        .into_inner()
                        .results
                        .into_iter()
                        .filter_map(|result| {
                            if result.error.is_some() {
                                return None;
                            }
                            result
                                .document
                                .and_then(|document| typed_item_id(document.typed_document))
                        })
                        .collect::<Vec<_>>();
                    actual.sort_unstable();
                    actual == expected
                })
        }
        _ => false,
    }
}

async fn measure_postgres(
    arguments: &Arguments,
    dsn: &str,
    workload: Workload,
    path: Path,
    repetition: u32,
) -> Result<Measurement, CompareError> {
    let (workers, connection_tasks) = connect_postgres(dsn, arguments.workers).await?;
    let barrier = Arc::new(Barrier::new(arguments.workers + 1));
    let mut tasks = Vec::with_capacity(arguments.workers);
    for (worker_index, worker) in workers.into_iter().enumerate() {
        let arguments = arguments.clone();
        let barrier = Arc::clone(&barrier);
        tasks.push(tokio::spawn(async move {
            run_postgres_worker(arguments, workload, path, worker_index, worker, barrier).await
        }));
    }
    barrier.wait().await;
    let result = merge_workers(tasks).await?;
    if result.warmup_errors > 0 {
        return Err(CompareError::WarmupCorrectness {
            path: path.name(),
            workload: workload.name(),
        });
    }
    for task in connection_tasks {
        task.abort();
    }
    Ok(measurement(arguments, workload, path, repetition, result))
}

async fn run_postgres_worker(
    arguments: Arguments,
    workload: Workload,
    path: Path,
    worker_index: usize,
    worker: PostgresWorker,
    barrier: Arc<Barrier>,
) -> WorkerResult {
    let stride = u64::try_from(arguments.workers).unwrap_or(1).max(1);
    let mut sequence = u64::try_from(worker_index).unwrap_or(0);
    let warmup_deadline = Instant::now() + Duration::from_secs(arguments.warmup_seconds);
    let mut warmup_errors = 0_u64;
    while Instant::now() < warmup_deadline {
        if !postgres_operation(&arguments, workload, path, sequence, &worker).await {
            warmup_errors = warmup_errors.saturating_add(1);
        }
        sequence = sequence.saturating_add(stride);
    }
    barrier.wait().await;
    let deadline = Instant::now() + Duration::from_secs(arguments.duration_seconds);
    let mut result = empty_worker_result();
    result.warmup_errors = warmup_errors;
    while Instant::now() < deadline {
        let started = Instant::now();
        let succeeded = postgres_operation(&arguments, workload, path, sequence, &worker).await;
        let _ = result.latency.record(duration_us(started.elapsed()).max(1));
        result.completed = result.completed.saturating_add(1);
        result.logical_lookups = result
            .logical_lookups
            .saturating_add(logical_lookups(&arguments, workload));
        if !succeeded {
            result.errors = result.errors.saturating_add(1);
        }
        sequence = sequence.saturating_add(stride);
    }
    result
}

async fn postgres_operation(
    arguments: &Arguments,
    workload: Workload,
    path: Path,
    sequence: u64,
    worker: &PostgresWorker,
) -> bool {
    let item_id =
        i64::try_from(deterministic_item(sequence, arguments.records)).unwrap_or(i64::MAX);
    match (workload, path) {
        (Workload::ItemKey, Path::Postgresql) => worker
            .client
            .query_one(&worker.key, &[&item_id])
            .await
            .is_ok_and(|row| row.get::<_, i64>(0) == item_id),
        (Workload::ItemString, Path::Postgresql) => {
            let item_code = format!("ITEM-{item_id:010}");
            worker
                .client
                .query_one(&worker.string, &[&item_code])
                .await
                .is_ok_and(|row| row.get::<_, i64>(0) == item_id)
        }
        (Workload::ItemRange, Path::Postgresql) => {
            let lower = range_lower(u64::try_from(item_id).unwrap_or(1), arguments.records);
            let upper = lower.saturating_add(RANGE_WIDTH - 1);
            worker
                .client
                .query(&worker.range, &[&lower, &upper])
                .await
                .is_ok_and(|rows| {
                    rows.len() == usize::try_from(RANGE_WIDTH).unwrap_or(100)
                        && rows.first().map(|row| row.get::<_, i64>(0)) == Some(lower)
                        && rows.last().map(|row| row.get::<_, i64>(0)) == Some(upper)
                })
        }
        (Workload::PlanningScreen, Path::PostgresqlSequential) => {
            let expected = screen_item_ids(sequence, arguments.records, arguments.batch_size);
            for expected_id in expected {
                let Ok(row) = worker.client.query_one(&worker.key, &[&expected_id]).await else {
                    return false;
                };
                if row.get::<_, i64>(0) != expected_id {
                    return false;
                }
            }
            true
        }
        (Workload::PlanningScreen, Path::PostgresqlSetBased) => {
            let expected = screen_item_ids(sequence, arguments.records, arguments.batch_size);
            worker
                .client
                .query(&worker.set_based, &[&expected])
                .await
                .is_ok_and(|rows| {
                    rows.len() == expected.len()
                        && rows
                            .iter()
                            .zip(expected)
                            .all(|(row, expected_id)| row.get::<_, i64>(0) == expected_id)
                })
        }
        _ => false,
    }
}

async fn connect_channels(endpoint: &str, count: usize) -> Result<Vec<Channel>, CompareError> {
    let endpoint = Endpoint::from_shared(endpoint.to_owned())?;
    let mut pending = JoinSet::new();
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

async fn connect_postgres(
    dsn: &str,
    count: usize,
) -> Result<(Vec<PostgresWorker>, Vec<JoinHandle<()>>), CompareError> {
    let mut config = tokio_postgres::Config::from_str(dsn)?;
    if let Ok(password) = env::var("PGPASSWORD") {
        config.password(password);
    }
    let mut workers = Vec::with_capacity(count);
    let mut connection_tasks = Vec::with_capacity(count);
    for _ in 0..count {
        let (client, connection) = config.connect(NoTls).await?;
        connection_tasks.push(tokio::spawn(async move {
            let _ = connection.await;
        }));
        let key = client
            .prepare("SELECT item_id FROM srotara_scm.item_member WHERE item_id = $1")
            .await?;
        let string = client
            .prepare(
                "SELECT item_id FROM srotara_scm.item_member WHERE item_code = $1 ORDER BY item_id LIMIT 1",
            )
            .await?;
        let range = client
            .prepare(
                "SELECT item_id FROM srotara_scm.item_member WHERE assortment_rank BETWEEN $1 AND $2 ORDER BY item_id LIMIT 100",
            )
            .await?;
        let set_based = client
            .prepare(
                "SELECT item_id FROM srotara_scm.item_member WHERE item_id = ANY($1::bigint[]) ORDER BY item_id",
            )
            .await?;
        workers.push(PostgresWorker {
            client,
            key,
            string,
            range,
            set_based,
        });
    }
    Ok((workers, connection_tasks))
}

async fn merge_workers(tasks: Vec<JoinHandle<WorkerResult>>) -> Result<WorkerResult, CompareError> {
    let mut result = empty_worker_result();
    for task in tasks {
        let worker = task.await?;
        result.completed = result.completed.saturating_add(worker.completed);
        result.logical_lookups = result
            .logical_lookups
            .saturating_add(worker.logical_lookups);
        result.warmup_errors = result.warmup_errors.saturating_add(worker.warmup_errors);
        result.errors = result.errors.saturating_add(worker.errors);
        result.latency.add(&worker.latency)?;
    }
    Ok(result)
}

fn empty_worker_result() -> WorkerResult {
    WorkerResult {
        completed: 0,
        logical_lookups: 0,
        warmup_errors: 0,
        errors: 0,
        latency: Histogram::new_with_bounds(1, MAX_LATENCY_MICROSECONDS, 3)
            .expect("constant histogram bounds are valid"),
    }
}

fn measurement(
    arguments: &Arguments,
    workload: Workload,
    path: Path,
    repetition: u32,
    result: WorkerResult,
) -> Measurement {
    let seconds = arguments.duration_seconds as f64;
    Measurement {
        workload: workload.name(),
        path: path.name(),
        repetition,
        operations: result.completed,
        logical_lookups: result.logical_lookups,
        operations_per_second: result.completed as f64 / seconds,
        logical_lookups_per_second: result.logical_lookups as f64 / seconds,
        errors: result.errors,
        latency_microseconds: latency(&result.latency),
    }
}

fn summaries(measurements: &[Measurement]) -> Vec<Summary> {
    let combinations = [
        (Workload::ItemKey, Path::Srotara),
        (Workload::ItemKey, Path::Postgresql),
        (Workload::ItemString, Path::Srotara),
        (Workload::ItemString, Path::Postgresql),
        (Workload::ItemRange, Path::Srotara),
        (Workload::ItemRange, Path::Postgresql),
        (Workload::PlanningScreen, Path::SrotaraBatch),
        (Workload::PlanningScreen, Path::PostgresqlSequential),
        (Workload::PlanningScreen, Path::PostgresqlSetBased),
    ];
    combinations
        .into_iter()
        .filter_map(|(workload, path)| summarize(measurements, workload, path))
        .collect()
}

fn summarize(measurements: &[Measurement], workload: Workload, path: Path) -> Option<Summary> {
    let matching = measurements
        .iter()
        .filter(|measurement| {
            measurement.workload == workload.name() && measurement.path == path.name()
        })
        .collect::<Vec<_>>();
    if matching.is_empty() {
        return None;
    }
    let operations = matching
        .iter()
        .map(|measurement| measurement.operations_per_second)
        .collect::<Vec<_>>();
    let lookups = matching
        .iter()
        .map(|measurement| measurement.logical_lookups_per_second)
        .collect::<Vec<_>>();
    Some(Summary {
        workload: workload.name(),
        path: path.name(),
        repetitions: matching.len(),
        median_operations_per_second: median_f64(&operations),
        minimum_operations_per_second: operations.iter().copied().fold(f64::INFINITY, f64::min),
        maximum_operations_per_second: operations.iter().copied().fold(0.0, f64::max),
        median_logical_lookups_per_second: median_f64(&lookups),
        median_latency_microseconds: Latency {
            minimum: median_u64(&matching, |measurement| {
                measurement.latency_microseconds.minimum
            }),
            p50: median_u64(&matching, |measurement| {
                measurement.latency_microseconds.p50
            }),
            p95: median_u64(&matching, |measurement| {
                measurement.latency_microseconds.p95
            }),
            p99: median_u64(&matching, |measurement| {
                measurement.latency_microseconds.p99
            }),
            p999: median_u64(&matching, |measurement| {
                measurement.latency_microseconds.p999
            }),
            maximum: median_u64(&matching, |measurement| {
                measurement.latency_microseconds.maximum
            }),
        },
        total_errors: matching.iter().map(|measurement| measurement.errors).sum(),
    })
}

fn median_f64(values: &[f64]) -> f64 {
    let mut values = values.to_vec();
    values.sort_by(f64::total_cmp);
    values[values.len() / 2]
}

fn median_u64<F>(measurements: &[&Measurement], value: F) -> u64
where
    F: Fn(&Measurement) -> u64,
{
    let mut values = measurements
        .iter()
        .map(|measurement| value(measurement))
        .collect::<Vec<_>>();
    values.sort_unstable();
    values[values.len() / 2]
}

fn deterministic_item(operation: u64, records: u64) -> u64 {
    operation
        .wrapping_mul(1_103_515_243)
        .wrapping_add(20_260_801)
        % records
        + 1
}

fn range_lower(item_id: u64, records: u64) -> i64 {
    let maximum = records.saturating_sub(u64::try_from(RANGE_WIDTH).unwrap_or(100)) + 1;
    i64::try_from(item_id.min(maximum)).unwrap_or(1)
}

fn screen_item_ids(operation: u64, records: u64, batch_size: usize) -> Vec<i64> {
    let first = deterministic_item(operation, records).saturating_sub(1);
    let mut ids = (0..batch_size)
        .map(|offset| {
            let offset = u64::try_from(offset).unwrap_or(0);
            i64::try_from((first + offset) % records + 1).unwrap_or(i64::MAX)
        })
        .collect::<Vec<_>>();
    ids.sort_unstable();
    ids
}

fn int64_key(item_id: u64) -> api::PrimaryKey {
    int64_key_i64(i64::try_from(item_id).unwrap_or(i64::MAX))
}

fn int64_key_i64(item_id: i64) -> api::PrimaryKey {
    api::PrimaryKey {
        value: Some(api::primary_key::Value::Int64Value(item_id)),
    }
}

fn bound(value: i64) -> api::QueryBound {
    api::QueryBound {
        value: Some(api::FieldValue {
            kind: Some(api::field_value::Kind::Int64Value(value)),
        }),
        inclusive: true,
    }
}

#[allow(deprecated)]
fn query_request(expression: api::QueryExpression, limit: u32) -> api::ExecuteQueryRequest {
    api::ExecuteQueryRequest {
        collection: "SCMItemMember".to_owned(),
        query: Vec::new(),
        expression: Some(expression),
        fields: vec!["item_id".to_owned()],
        limit,
        explain: false,
        cursor: String::new(),
        custom_predicate: None,
        consistency: api::ConsistencyLevel::Unspecified.into(),
        partial_result_policy: api::PartialResultPolicy::Unspecified.into(),
        topology_epoch: 0,
        response_format: api::DocumentResponseFormat::Typed.into(),
    }
}

fn query_ids(
    response: Result<tonic::Response<api::QueryResponse>, tonic::Status>,
) -> Option<Vec<i64>> {
    response
        .ok()?
        .into_inner()
        .typed_documents
        .into_iter()
        .map(|document| typed_item_id(Some(document)))
        .collect()
}

fn typed_item_id(document: Option<api::TypedDocument>) -> Option<i64> {
    document?
        .fields
        .into_iter()
        .find(|field| field.name == "item_id")?
        .value?
        .kind
        .and_then(|kind| match kind {
            api::field_value::Kind::Int64Value(value) => Some(value),
            _ => None,
        })
}

const fn logical_lookups(arguments: &Arguments, workload: Workload) -> u64 {
    match workload {
        Workload::PlanningScreen => arguments.batch_size as u64,
        Workload::ItemKey | Workload::ItemString | Workload::ItemRange => 1,
    }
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

fn redact_postgres_dsn(dsn: &str) -> String {
    let Some(scheme_end) = dsn.find("://") else {
        return "postgresql://<redacted>".to_owned();
    };
    let authority_start = scheme_end + 3;
    let Some(at_offset) = dsn[authority_start..].find('@') else {
        return dsn.to_owned();
    };
    let at = authority_start + at_offset;
    let Some(colon_offset) = dsn[authority_start..at].find(':') else {
        return dsn.to_owned();
    };
    let colon = authority_start + colon_offset;
    format!("{}:<redacted>{}", &dsn[..colon], &dsn[at..])
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use super::{deterministic_item, redact_postgres_dsn, screen_item_ids};

    #[test]
    fn deterministic_items_stay_in_the_declared_population() {
        for operation in 0..10_000 {
            let item = deterministic_item(operation, 100_000);
            assert!((1..=100_000).contains(&item));
        }
    }

    #[test]
    fn deterministic_items_cover_the_complete_scm_population() {
        let items = (0..100_000)
            .map(|operation| deterministic_item(operation, 100_000))
            .collect::<HashSet<_>>();
        assert_eq!(items.len(), 100_000);
    }

    #[test]
    fn screen_wraps_without_duplicates() {
        let ids = screen_item_ids(7, 1_000, 256);
        assert_eq!(ids.len(), 256);
        let mut unique = ids.clone();
        unique.sort_unstable();
        unique.dedup();
        assert_eq!(unique.len(), 256);
    }

    #[test]
    fn postgres_password_is_redacted() {
        assert_eq!(
            redact_postgres_dsn("postgresql://postgres:secret@127.0.0.1:5432/postgres"),
            "postgresql://postgres:<redacted>@127.0.0.1:5432/postgres"
        );
        assert_eq!(
            redact_postgres_dsn("postgresql://postgres@127.0.0.1/postgres"),
            "postgresql://postgres@127.0.0.1/postgres"
        );
    }
}
