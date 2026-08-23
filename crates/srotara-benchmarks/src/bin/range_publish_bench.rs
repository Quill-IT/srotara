use std::fs;
use std::hint::black_box;
use std::path::PathBuf;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use clap::Parser;
use hdrhistogram::Histogram;
use serde::Serialize;
use srotara_index::{RangeBuilder, RangeEntry};

#[derive(Debug, Parser)]
#[command(name = "range-publish-bench")]
struct Arguments {
    /// Deterministic scalar range entries sealed per run.
    #[arg(long, default_value_t = 50_000)]
    entries: usize,
    /// Independent build-and-publish runs.
    #[arg(long, default_value_t = 10)]
    iterations: usize,
    /// Optional JSON report path; stdout is always written.
    #[arg(long)]
    output: Option<PathBuf>,
}

#[derive(Debug, Serialize)]
struct Report {
    schema_version: u32,
    benchmark: &'static str,
    timestamp_epoch_seconds: u64,
    entries: usize,
    iterations: usize,
    file_bytes: u64,
    build_latency_nanoseconds: Latency,
    publish_latency_nanoseconds: Latency,
    checksum: u64,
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

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arguments = Arguments::parse();
    if arguments.entries == 0 || arguments.iterations == 0 {
        return Err("entries and iterations must be positive".into());
    }
    let temporary = tempfile::tempdir()?;
    let mut build_histogram = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3)?;
    let mut publish_histogram = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3)?;
    let mut file_bytes = 0_u64;
    let mut checksum = 0_u64;
    for iteration in 0..arguments.iterations {
        let build_started = Instant::now();
        let mut builder = RangeBuilder::new(arguments.entries.saturating_mul(96));
        for ordinal in 0..arguments.entries {
            let value = u64::try_from(ordinal)?;
            builder.add(RangeEntry {
                field_id: 2,
                value_type: 2,
                key: value.to_be_bytes().to_vec(),
                document_id: value.saturating_add(1),
            })?;
        }
        build_histogram.record(elapsed_ns(build_started))?;
        let path = temporary.path().join(format!("range-{iteration:02}.srt"));
        let publish_started = Instant::now();
        let (published, index) = builder.publish(
            &path,
            [47; 16],
            1,
            u64::try_from(iteration)?.saturating_add(1),
        )?;
        publish_histogram.record(elapsed_ns(publish_started))?;
        black_box(&index);
        file_bytes = published.length;
        checksum = checksum.wrapping_add(file_bytes.rotate_left(u32::try_from(iteration % 64)?));
    }
    let report = Report {
        schema_version: 1,
        benchmark: "immutable-range-publish",
        timestamp_epoch_seconds: SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs(),
        entries: arguments.entries,
        iterations: arguments.iterations,
        file_bytes,
        build_latency_nanoseconds: latency(&build_histogram),
        publish_latency_nanoseconds: latency(&publish_histogram),
        checksum,
    };
    let json = serde_json::to_string_pretty(&report)?;
    println!("{json}");
    if let Some(path) = arguments.output {
        fs::write(path, format!("{json}\n"))?;
    }
    Ok(())
}

fn elapsed_ns(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos())
        .unwrap_or(u64::MAX)
        .max(1)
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
