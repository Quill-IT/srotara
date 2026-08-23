use std::fs::{self, File};
use std::hint::black_box;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use clap::Parser;
use hdrhistogram::Histogram;
use serde::Serialize;
use srotara_index::{MutableDocumentDelta, PrimaryEntry, PrimaryRecordRef};

const HEADER_OFFSET: u64 = 64;
const HEADER_LEN: u64 = 128;
const SLOT_LEN: u64 = 80;

#[derive(Debug, Parser)]
#[command(name = "mutable-document-write-bench")]
struct Arguments {
    /// Sequential active-generation identities inserted through the current-document table.
    #[arg(long, default_value_t = 50_000)]
    records: usize,
    /// Preallocated mutable document mapping bytes.
    #[arg(long, default_value_t = 32 * 1024 * 1024)]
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
    if arguments.records == 0 || arguments.mapped_bytes < 64 * 1024 {
        return Err("records must be positive and mapped bytes at least 64 KiB".into());
    }
    let temporary = tempfile::tempdir()?;
    let path = temporary.path().join("mutable-document-write.srt");
    let mut delta = MutableDocumentDelta::create(&path, [43; 16], 1, 1, arguments.mapped_bytes)?;
    let mut histogram = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3)?;
    let started = Instant::now();
    let mut checksum = 0_u64;
    for document_id in 1..=arguments.records {
        let operation_started = Instant::now();
        let document_id = u64::try_from(document_id)?;
        delta.upsert(PrimaryEntry {
            document_id,
            record: PrimaryRecordRef {
                file_generation: 1,
                record_offset: document_id.saturating_mul(128),
                record_length: 88,
                schema_version: 1,
                document_version: 1,
                commit_sequence: document_id,
                effective_expiration_utc_micros: None,
                tombstone: false,
            },
        })?;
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
        benchmark: "mutable-document-ordered-write",
        timestamp_epoch_seconds: SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs(),
        records: arguments.records,
        mapped_bytes: arguments.mapped_bytes,
        used_bytes: read_used_bytes(&path, arguments.mapped_bytes)?,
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

fn read_used_bytes(path: &Path, mapped_bytes: usize) -> Result<u64, Box<dyn std::error::Error>> {
    let mut file = File::open(path)?;
    file.seek(SeekFrom::Start(HEADER_OFFSET + 8))?;
    let mut bytes = [0_u8; 8];
    file.read_exact(&mut bytes)?;
    let slot_count = u64::from_le_bytes(bytes);
    let slots_end = HEADER_OFFSET
        .saturating_add(HEADER_LEN)
        .saturating_add(slot_count.saturating_mul(SLOT_LEN));
    file.seek(SeekFrom::Start(HEADER_OFFSET + 24))?;
    file.read_exact(&mut bytes)?;
    let possible_arena_tail = u64::from_le_bytes(bytes);
    let mapped_bytes = u64::try_from(mapped_bytes)?;
    Ok(
        if possible_arena_tail >= slots_end && possible_arena_tail <= mapped_bytes {
            possible_arena_tail
        } else {
            slots_end
        },
    )
}
