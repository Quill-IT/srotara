use std::fs::{self, File};
use std::hint::black_box;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use clap::Parser;
use hdrhistogram::Histogram;
use serde::Serialize;
use srotara_index::{EqualityTerm, MutableEqualityDelta};

const DELTA_HEADER_OFFSET: u64 = 64;
const ARENA_TAIL_HEADER_OFFSET: u64 = DELTA_HEADER_OFFSET + 32;

#[derive(Debug, Parser)]
#[command(name = "mutable-equality-write-bench")]
struct Arguments {
    /// Sequential document identities inserted into one dense term.
    #[arg(long, default_value_t = 50_000)]
    records: usize,
    /// Preallocated mutable equality mapping bytes.
    #[arg(long, default_value_t = 16 * 1024 * 1024)]
    mapped_bytes: usize,
    /// Optional JSON report path; stdout is always written.
    #[arg(long)]
    output: Option<PathBuf>,
}

#[derive(Debug, Serialize)]
struct Report {
    schema_version: u32,
    benchmark: &'static str,
    timestamp_epoch_seconds: u64,
    records: usize,
    mapped_bytes: usize,
    used_bytes: u64,
    operations_per_second: f64,
    latency_nanoseconds: Latency,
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
    if arguments.records < 4_096 || arguments.mapped_bytes < 64 * 1024 {
        return Err("records must be at least 4096 and mapped bytes at least 64 KiB".into());
    }
    let temporary = tempfile::tempdir()?;
    let path = temporary.path().join("mutable-equality-write.srt");
    let mut delta = MutableEqualityDelta::create(&path, [41; 16], 1, 1, arguments.mapped_bytes)?;
    let term = EqualityTerm {
        field_id: 1,
        value_type: 1,
        is_null: false,
        value: b"all".to_vec(),
    };
    let mut histogram = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3)?;
    let started = Instant::now();
    let mut checksum = 0_u64;
    for document_id in 1..=arguments.records {
        let operation_started = Instant::now();
        let document_id = u64::try_from(document_id)?;
        delta.add_document(std::slice::from_ref(&term), document_id)?;
        black_box(&delta);
        checksum = checksum
            .wrapping_add(document_id.rotate_left(u32::try_from(document_id % 64).unwrap_or(0)));
        histogram.record(
            u64::try_from(operation_started.elapsed().as_nanos())
                .unwrap_or(u64::MAX)
                .max(1),
        )?;
    }
    let duration = started.elapsed().as_secs_f64().max(f64::EPSILON);
    delta.flush()?;
    drop(delta);
    let report = Report {
        schema_version: 1,
        benchmark: "mutable-equality-dense-write",
        timestamp_epoch_seconds: SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs(),
        records: arguments.records,
        mapped_bytes: arguments.mapped_bytes,
        used_bytes: read_arena_tail(&path)?,
        operations_per_second: arguments.records as f64 / duration,
        latency_nanoseconds: Latency {
            minimum: histogram.min(),
            p50: histogram.value_at_quantile(0.50),
            p95: histogram.value_at_quantile(0.95),
            p99: histogram.value_at_quantile(0.99),
            p999: histogram.value_at_quantile(0.999),
            maximum: histogram.max(),
        },
        checksum,
    };
    let json = serde_json::to_string_pretty(&report)?;
    println!("{json}");
    if let Some(path) = arguments.output {
        fs::write(path, format!("{json}\n"))?;
    }
    Ok(())
}

fn read_arena_tail(path: &Path) -> Result<u64, Box<dyn std::error::Error>> {
    let mut file = File::open(path)?;
    file.seek(SeekFrom::Start(ARENA_TAIL_HEADER_OFFSET))?;
    let mut bytes = [0_u8; 8];
    file.read_exact(&mut bytes)?;
    Ok(u64::from_le_bytes(bytes))
}
