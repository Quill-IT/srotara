use std::fs;
use std::hint::black_box;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use clap::Parser;
use hdrhistogram::Histogram;
use serde::Serialize;
use srotara_catalog::{
    Cardinality, Catalog, CollectionDefinition, ExpirationPolicy, FieldDefinition, IndexDefinition,
    IndexType, ValueType,
};
use srotara_engine::{
    DocumentEngine, EngineConfig, ExpirationInput, PrimaryKey, encode_primary_key,
};
use srotara_query::{Expression, QueryValue};
use srotara_storage::{
    RecordCardinality, RecordField, RecordMetadata, RecordValue, RecordValueType, encode_record,
    parse_record,
};

#[derive(Debug, Parser)]
#[command(name = "engine-hot-path-bench")]
struct Arguments {
    /// Deterministic records loaded before measurement.
    #[arg(long, default_value_t = 50_000)]
    records: usize,
    /// Timed operations per workload.
    #[arg(long, default_value_t = 100_000)]
    iterations: usize,
    /// Mutable mmap generation bytes; small values deliberately create sealed generations.
    #[arg(long, default_value_t = 4 * 1024 * 1024)]
    generation_bytes: usize,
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
    iterations: usize,
    sealed_generations: u64,
    workloads: Vec<WorkloadResult>,
}

#[derive(Debug, Serialize)]
struct WorkloadResult {
    name: &'static str,
    operations: usize,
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
    if arguments.records < 2 || arguments.iterations == 0 {
        return Err("records must be at least two and iterations must be positive".into());
    }
    let temporary = tempfile::tempdir()?;
    let catalog = Arc::new(Catalog::open(temporary.path())?);
    catalog.create(&definition(), "engine-hot-path-create")?;
    let engine = DocumentEngine::open(
        temporary.path(),
        Arc::clone(&catalog),
        EngineConfig {
            minimum_free_disk_bytes: 0,
            emergency_reserve_bytes: 0,
            performance_sample_rate: 0,
            recovery_log_bytes: arguments.generation_bytes,
            primary_delta_bytes: arguments.generation_bytes,
            ..EngineConfig::default()
        },
    )?;
    load(&engine, arguments.records)?;
    engine.flush_all()?;
    put_record(&engine, arguments.records - 1)?;

    let descriptor = catalog.get("Phase0HotPath")?;
    let canonical_key_input = PrimaryKey::String("record-00000000".to_owned());
    let primary_projection = vec!["id".to_owned()];
    let two_field_projection = vec!["category".to_owned(), "payload".to_owned()];
    let query_projection = vec!["category".to_owned()];
    let equality = Expression::Equals {
        field: "category".to_owned(),
        value: QueryValue::String("group-0001".to_owned()),
    };
    let storage = engine.status("Phase0HotPath")?;
    let codec_record = encode_record(
        RecordMetadata {
            document_id: 1,
            document_version: 1,
            commit_sequence: 1,
            schema_version: 1,
            effective_expiration_utc_micros: None,
            tombstone: false,
        },
        &[
            RecordField {
                field_id: 1,
                value_type: RecordValueType::String,
                cardinality: RecordCardinality::Scalar,
                value: RecordValue::String("record-00000001".to_owned()),
            },
            RecordField {
                field_id: 2,
                value_type: RecordValueType::String,
                cardinality: RecordCardinality::Scalar,
                value: RecordValue::String("group-0001".to_owned()),
            },
            RecordField {
                field_id: 3,
                value_type: RecordValueType::String,
                cardinality: RecordCardinality::Scalar,
                value: RecordValue::String("x".repeat(128)),
            },
        ],
    )?;
    let mut workloads = Vec::with_capacity(9);
    workloads.push(measure(
        "canonical-string-key-encode",
        arguments.iterations,
        |_| {
            let canonical = encode_primary_key(&descriptor, &canonical_key_input)?;
            Ok(u64::try_from(black_box(canonical).len()).unwrap_or(u64::MAX))
        },
    )?);
    workloads.push(measure(
        "record-parse-checksum-validate",
        arguments.iterations,
        |_| {
            let view = parse_record(&codec_record)?;
            Ok(u64::try_from(view.field_count()).unwrap_or(u64::MAX))
        },
    )?);
    workloads.push(measure("active-primary-hit", arguments.iterations, |_| {
        let document = engine.get(
            "Phase0HotPath",
            &PrimaryKey::String(format!("record-{:08}", arguments.records - 1)),
            &[],
        )?;
        Ok(u64::try_from(document.to_json()?.len()).unwrap_or(u64::MAX))
    })?);
    workloads.push(measure("sealed-primary-hit", arguments.iterations, |_| {
        let document = engine.get(
            "Phase0HotPath",
            &PrimaryKey::String("record-00000000".to_owned()),
            &[],
        )?;
        Ok(u64::try_from(document.to_json()?.len()).unwrap_or(u64::MAX))
    })?);
    workloads.push(measure(
        "primary-key-miss",
        arguments.iterations,
        |index| {
            let result = engine.get(
                "Phase0HotPath",
                &PrimaryKey::String(format!("missing-{index:08}")),
                &[],
            );
            Ok(u64::from(result.is_err()))
        },
    )?);
    workloads.push(measure(
        "primary-key-only-projection",
        arguments.iterations,
        |index| {
            let document = engine.get(
                "Phase0HotPath",
                &PrimaryKey::String(format!("record-{:08}", index % arguments.records)),
                &primary_projection,
            )?;
            Ok(u64::try_from(document.to_json()?.len()).unwrap_or(u64::MAX))
        },
    )?);
    workloads.push(measure(
        "two-field-projection",
        arguments.iterations,
        |index| {
            let document = engine.get(
                "Phase0HotPath",
                &PrimaryKey::String(format!("record-{:08}", index % arguments.records)),
                &two_field_projection,
            )?;
            Ok(u64::try_from(document.to_json()?.len()).unwrap_or(u64::MAX))
        },
    )?);
    workloads.push(measure("full-projection", arguments.iterations, |index| {
        let document = engine.get(
            "Phase0HotPath",
            &PrimaryKey::String(format!("record-{:08}", index % arguments.records)),
            &[],
        )?;
        Ok(u64::try_from(document.to_json()?.len()).unwrap_or(u64::MAX))
    })?);
    workloads.push(measure(
        "string-equality-index",
        arguments.iterations,
        |_| {
            let result = engine.query("Phase0HotPath", &equality, &query_projection, 100)?;
            Ok(u64::try_from(result.documents.len()).unwrap_or(u64::MAX))
        },
    )?);

    let report = Report {
        schema_version: 1,
        benchmark: "phase0-engine-hot-path",
        timestamp_epoch_seconds: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
        records: arguments.records,
        iterations: arguments.iterations,
        sealed_generations: storage.sealed_generations,
        workloads,
    };
    let json = serde_json::to_string_pretty(&report)?;
    println!("{json}");
    if let Some(path) = arguments.output {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(path, format!("{json}\n"))?;
    }
    Ok(())
}

fn definition() -> CollectionDefinition {
    CollectionDefinition {
        name: "Phase0HotPath".to_owned(),
        schema_version: 1,
        expiration: ExpirationPolicy::default(),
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
                name: "payload".to_owned(),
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

fn load(engine: &DocumentEngine, records: usize) -> Result<(), Box<dyn std::error::Error>> {
    for index in 0..records {
        put_record(engine, index)?;
    }
    Ok(())
}

fn put_record(engine: &DocumentEngine, index: usize) -> Result<(), Box<dyn std::error::Error>> {
    let json = serde_json::to_vec(&serde_json::json!({
        "id": format!("record-{index:08}"),
        "category": format!("group-{:04}", index % 1_000),
        "payload": "x".repeat(128),
    }))?;
    engine.put_json("Phase0HotPath", &json, ExpirationInput::Default)?;
    Ok(())
}

fn measure<F>(
    name: &'static str,
    iterations: usize,
    mut operation: F,
) -> Result<WorkloadResult, Box<dyn std::error::Error>>
where
    F: FnMut(usize) -> Result<u64, srotara_engine::EngineError>,
{
    let mut histogram = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3)?;
    let started = Instant::now();
    let mut checksum = 0_u64;
    for index in 0..iterations {
        let operation_started = Instant::now();
        checksum = checksum.wrapping_add(
            black_box(operation(index)?).rotate_left(u32::try_from(index % 64).unwrap_or(0)),
        );
        let elapsed = u64::try_from(operation_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        histogram.record(elapsed.max(1))?;
    }
    let duration = started.elapsed().as_secs_f64().max(f64::EPSILON);
    Ok(WorkloadResult {
        name,
        operations: iterations,
        operations_per_second: iterations as f64 / duration,
        latency_nanoseconds: Latency {
            minimum: histogram.min(),
            p50: histogram.value_at_quantile(0.50),
            p95: histogram.value_at_quantile(0.95),
            p99: histogram.value_at_quantile(0.99),
            p999: histogram.value_at_quantile(0.999),
            maximum: histogram.max(),
        },
        checksum,
    })
}
