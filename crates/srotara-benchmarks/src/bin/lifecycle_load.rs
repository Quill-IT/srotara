use std::path::PathBuf;
use std::process::ExitCode;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use clap::Parser;
use hdrhistogram::Histogram;
use serde::Serialize;
use srotara_api::v1::lifecycle_service_client::LifecycleServiceClient;
use srotara_api::v1::{GetServerInfoRequest, HealthRequest};
use thiserror::Error;

#[derive(Debug, Parser)]
#[command(name = "lifecycle-load")]
struct Arguments {
    /// Srotara gRPC endpoint.
    #[arg(long)]
    endpoint: String,
    /// Independent concurrent clients.
    #[arg(long, default_value_t = 100)]
    clients: usize,
    /// Test duration in seconds.
    #[arg(long, default_value_t = 300)]
    duration_seconds: u64,
    /// Optional benchmark-result JSON path; stdout is always written.
    #[arg(long)]
    output: Option<PathBuf>,
}

#[derive(Debug)]
struct WorkerResult {
    calls: u64,
    errors: u64,
    unary_histogram: Histogram<u64>,
    connection_histogram: Histogram<u64>,
}

#[derive(Debug, Serialize)]
struct BenchmarkResult {
    schema_version: u32,
    benchmark: &'static str,
    timestamp_epoch_seconds: u64,
    server_endpoint: String,
    clients: usize,
    duration_seconds: f64,
    calls: u64,
    errors: u64,
    throughput_calls_per_second: f64,
    unary_latency_microseconds: Latency,
    connection_latency_microseconds: Latency,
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
    #[error("clients must be between 1 and 10,000")]
    InvalidClients,
    #[error("duration-seconds must be between 1 and 3,600")]
    InvalidDuration,
    #[error("unable to connect to server: {0}")]
    Connect(#[from] tonic::transport::Error),
    #[error("worker task failed: {0}")]
    Join(#[from] tokio::task::JoinError),
    #[error("histogram operation failed: {0}")]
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
            eprintln!("lifecycle load test failed: {error}");
            ExitCode::from(1)
        }
    }
}

async fn run() -> Result<(), LoadError> {
    let arguments = Arguments::parse();
    if !(1..=10_000).contains(&arguments.clients) {
        return Err(LoadError::InvalidClients);
    }
    if !(1..=3_600).contains(&arguments.duration_seconds) {
        return Err(LoadError::InvalidDuration);
    }

    // Validate the endpoint before creating a large task set.
    let _ = LifecycleServiceClient::connect(arguments.endpoint.clone()).await?;
    let started = Instant::now();
    let deadline = started + Duration::from_secs(arguments.duration_seconds);
    let mut tasks = Vec::with_capacity(arguments.clients);

    for worker_id in 0..arguments.clients {
        let endpoint = arguments.endpoint.clone();
        tasks.push(tokio::spawn(async move {
            run_worker(worker_id, endpoint, deadline).await
        }));
    }

    let mut unary_histogram = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3)
        .expect("constant histogram bounds are valid");
    let mut connection_histogram = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3)
        .expect("constant histogram bounds are valid");
    let mut calls = 0_u64;
    let mut errors = 0_u64;
    for task in tasks {
        let worker = task.await?;
        calls = calls.saturating_add(worker.calls);
        errors = errors.saturating_add(worker.errors);
        unary_histogram.add(&worker.unary_histogram)?;
        connection_histogram.add(&worker.connection_histogram)?;
    }
    let elapsed = started.elapsed();

    let result = BenchmarkResult {
        schema_version: 1,
        benchmark: "phase0-lifecycle-grpc",
        timestamp_epoch_seconds: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
        server_endpoint: arguments.endpoint,
        clients: arguments.clients,
        duration_seconds: elapsed.as_secs_f64(),
        calls,
        errors,
        throughput_calls_per_second: calls as f64 / elapsed.as_secs_f64(),
        unary_latency_microseconds: latency(&unary_histogram),
        connection_latency_microseconds: latency(&connection_histogram),
    };
    let json = serde_json::to_string_pretty(&result)?;
    println!("{json}");
    if let Some(path) = arguments.output {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(path, format!("{json}\n"))?;
    }
    Ok(())
}

async fn run_worker(worker_id: usize, endpoint: String, deadline: Instant) -> WorkerResult {
    let mut unary_histogram = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3)
        .expect("constant histogram bounds are valid");
    let mut connection_histogram = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3)
        .expect("constant histogram bounds are valid");
    let connection_started = Instant::now();
    let Ok(mut client) = LifecycleServiceClient::connect(endpoint).await else {
        return WorkerResult {
            calls: 0,
            errors: 1,
            unary_histogram,
            connection_histogram,
        };
    };
    let connection_latency =
        u64::try_from(connection_started.elapsed().as_micros()).unwrap_or(u64::MAX);
    let _ = connection_histogram.record(connection_latency.max(1));
    let mut calls = 0_u64;
    let mut errors = 0_u64;

    while Instant::now() < deadline {
        let call_started = Instant::now();
        let result = match (calls + worker_id as u64) % 3 {
            0 => client.liveness(HealthRequest {}).await.map(|_| ()),
            1 => client.readiness(HealthRequest {}).await.map(|_| ()),
            _ => client
                .get_server_info(GetServerInfoRequest {})
                .await
                .map(|_| ()),
        };
        let latency = u64::try_from(call_started.elapsed().as_micros()).unwrap_or(u64::MAX);
        let _ = unary_histogram.record(latency.max(1));
        calls = calls.saturating_add(1);
        if result.is_err() {
            errors = errors.saturating_add(1);
        }
    }

    WorkerResult {
        calls,
        errors,
        unary_histogram,
        connection_histogram,
    }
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
