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
    DocumentEngine, EngineConfig, ExpirationInput, PrimaryKey, QueryResult, encode_primary_key,
};
use srotara_query::{Expression, QueryBound, QueryValue};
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
    mutable_sealed_generations: u64,
    mutable_mapped_bytes: u64,
    sealed_generations: u64,
    mapped_bytes: u64,
    workloads: Vec<WorkloadResult>,
}

#[derive(Debug, Serialize)]
struct WorkloadResult {
    name: String,
    operations: usize,
    operations_per_second: f64,
    latency_nanoseconds: Latency,
    checksum: u64,
    primary_generation_probes: u64,
    validated_documents: u64,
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

    let primary_projection = vec!["id".to_owned()];
    let query_projection = vec!["category".to_owned()];
    let equality = Expression::Equals {
        field: "category".to_owned(),
        value: QueryValue::String("group-0001".to_owned()),
    };
    let dense_equality = Expression::Equals {
        field: "cohort".to_owned(),
        value: QueryValue::String("all".to_owned()),
    };
    let parity_even = Expression::Equals {
        field: "parity".to_owned(),
        value: QueryValue::String("even".to_owned()),
    };
    let parity_odd = Expression::Equals {
        field: "parity".to_owned(),
        value: QueryValue::String("odd".to_owned()),
    };
    let selective_boolean = Expression::And(vec![equality.clone(), dense_equality.clone()]);
    let dense_union = Expression::Or(vec![parity_even, parity_odd]);
    let anchored_not = Expression::And(vec![
        equality.clone(),
        Expression::Not(Box::new(Expression::Equals {
            field: "category".to_owned(),
            value: QueryValue::String("group-0002".to_owned()),
        })),
    ]);
    let standalone_not = Expression::Not(Box::new(equality.clone()));
    let range_one = numeric_range(10_000, 10_000);
    let range_hundred = numeric_range(10_000, 10_099);
    let range_ten_thousand = numeric_range(10_000, 19_999);
    let mutable_storage = engine.status("Phase0HotPath")?;
    let mut workloads = Vec::with_capacity(96);
    let full_result_iterations = arguments.iterations.div_ceil(100).clamp(5, 50);
    let candidate_matrix = [
        (
            "dense-equality",
            &dense_equality,
            arguments.records.min(10_000),
        ),
        (
            "sparse-equality",
            &equality,
            arguments.records.div_ceil(1_000),
        ),
        (
            "dense-and-selective",
            &selective_boolean,
            arguments.records.div_ceil(1_000),
        ),
        ("dense-or", &dense_union, arguments.records.min(10_000)),
        (
            "selective-and-not",
            &anchored_not,
            arguments.records.div_ceil(1_000),
        ),
        (
            "standalone-not",
            &standalone_not,
            arguments
                .records
                .saturating_sub(arguments.records.div_ceil(1_000))
                .min(10_000),
        ),
    ];
    let range_matrix = [
        ("range-1", &range_one, 1),
        ("range-100", &range_hundred, 100),
        ("range-10000", &range_ten_thousand, 10_000),
    ];
    measure_candidate_matrix(
        &engine,
        "mutable",
        &candidate_matrix,
        &primary_projection,
        arguments.iterations,
        full_result_iterations,
        &mut workloads,
    )?;
    measure_candidate_matrix(
        &engine,
        "mutable",
        &range_matrix,
        &primary_projection,
        arguments.iterations,
        full_result_iterations,
        &mut workloads,
    )?;
    for (name, expression) in [
        ("mutable-string-equality-50-candidates", &equality),
        ("mutable-string-equality-50000-candidates", &dense_equality),
    ] {
        workloads.push(measure(name, arguments.iterations, |_| {
            let result = engine.query("Phase0HotPath", expression, &primary_projection, 1)?;
            Ok(u64::try_from(result.documents.len()).unwrap_or(u64::MAX))
        })?);
    }
    workloads.push(measure(
        "mutable-boolean-dense-and-selective-limit-1",
        arguments.iterations,
        |_| {
            let result =
                engine.query("Phase0HotPath", &selective_boolean, &primary_projection, 1)?;
            Ok(u64::try_from(result.documents.len()).unwrap_or(u64::MAX))
        },
    )?);
    workloads.push(measure(
        "mutable-boolean-dense-and-selective-all",
        arguments.iterations,
        |_| {
            let result = engine.query(
                "Phase0HotPath",
                &selective_boolean,
                &primary_projection,
                100,
            )?;
            Ok(u64::try_from(result.documents.len()).unwrap_or(u64::MAX))
        },
    )?);
    for (name, expression) in [
        ("mutable-numeric-range-1-candidate", &range_one),
        ("mutable-numeric-range-100-candidates", &range_hundred),
        (
            "mutable-numeric-range-10000-candidates",
            &range_ten_thousand,
        ),
    ] {
        workloads.push(measure(name, arguments.iterations, |_| {
            let result = engine.query("Phase0HotPath", expression, &primary_projection, 1)?;
            Ok(u64::try_from(result.documents.len()).unwrap_or(u64::MAX))
        })?);
    }

    engine.flush_all()?;
    measure_candidate_matrix(
        &engine,
        "sealed",
        &candidate_matrix,
        &primary_projection,
        arguments.iterations,
        full_result_iterations,
        &mut workloads,
    )?;
    measure_candidate_matrix(
        &engine,
        "sealed",
        &range_matrix,
        &primary_projection,
        arguments.iterations,
        full_result_iterations,
        &mut workloads,
    )?;
    put_record(&engine, arguments.records - 1)?;

    let descriptor = catalog.get("Phase0HotPath")?;
    let canonical_key_input = PrimaryKey::String("record-00000000".to_owned());
    let two_field_projection = vec!["category".to_owned(), "payload".to_owned()];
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
    workloads.push(measure_query(
        "sealed-visibility-50-results",
        arguments.iterations,
        |_| engine.query("Phase0HotPath", &equality, &query_projection, 100),
    )?);
    for (name, expression) in [
        ("numeric-range-1-candidate", &range_one),
        ("numeric-range-100-candidates", &range_hundred),
        ("numeric-range-10000-candidates", &range_ten_thousand),
    ] {
        workloads.push(measure(name, arguments.iterations, |_| {
            let result = engine.query("Phase0HotPath", expression, &primary_projection, 1)?;
            Ok(u64::try_from(result.documents.len()).unwrap_or(u64::MAX))
        })?);
    }

    let report = Report {
        schema_version: 1,
        benchmark: "phase0-engine-hot-path",
        timestamp_epoch_seconds: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
        records: arguments.records,
        iterations: arguments.iterations,
        mutable_sealed_generations: mutable_storage.sealed_generations,
        mutable_mapped_bytes: mutable_storage.mapped_bytes,
        sealed_generations: storage.sealed_generations,
        mapped_bytes: storage.mapped_bytes,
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
                name: "cohort".to_owned(),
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
                name: "parity".to_owned(),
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
            FieldDefinition {
                name: "score".to_owned(),
                value_type: ValueType::Int64,
                cardinality: Cardinality::Scalar,
                key: false,
                index: Some(IndexDefinition {
                    index_type: IndexType::Numeric,
                }),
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
        "cohort": "all",
        "parity": if index % 2 == 0 { "even" } else { "odd" },
        "payload": "x".repeat(128),
        "score": i64::try_from(index)?,
    }))?;
    engine.put_json("Phase0HotPath", &json, ExpirationInput::Default)?;
    Ok(())
}

fn numeric_range(lower: i64, upper: i64) -> Expression {
    Expression::Range {
        field: "score".to_owned(),
        lower: Some(QueryBound {
            value: QueryValue::Int64(lower),
            inclusive: true,
        }),
        upper: Some(QueryBound {
            value: QueryValue::Int64(upper),
            inclusive: true,
        }),
    }
}

fn measure<F>(
    name: &str,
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
        name: name.to_owned(),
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
        primary_generation_probes: 0,
        validated_documents: 0,
    })
}

fn measure_query<F>(
    name: &str,
    iterations: usize,
    mut operation: F,
) -> Result<WorkloadResult, Box<dyn std::error::Error>>
where
    F: FnMut(usize) -> Result<QueryResult, srotara_engine::EngineError>,
{
    let mut histogram = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3)?;
    let started = Instant::now();
    let mut checksum = 0_u64;
    let mut primary_generation_probes = 0_u64;
    let mut validated_documents = 0_u64;
    for index in 0..iterations {
        let operation_started = Instant::now();
        let result = black_box(operation(index)?);
        checksum = checksum.wrapping_add(
            u64::try_from(result.documents.len())
                .unwrap_or(u64::MAX)
                .rotate_left(u32::try_from(index % 64).unwrap_or(0)),
        );
        primary_generation_probes =
            primary_generation_probes.saturating_add(result.explain.primary_generation_probes);
        validated_documents =
            validated_documents.saturating_add(result.explain.validated_documents);
        let elapsed = u64::try_from(operation_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        histogram.record(elapsed.max(1))?;
    }
    let duration = started.elapsed().as_secs_f64().max(f64::EPSILON);
    Ok(WorkloadResult {
        name: name.to_owned(),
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
        primary_generation_probes,
        validated_documents,
    })
}

#[allow(clippy::too_many_arguments)]
fn measure_candidate_matrix(
    engine: &DocumentEngine,
    storage: &str,
    expressions: &[(&str, &Expression, usize)],
    projection: &[String],
    iterations: usize,
    full_result_iterations: usize,
    results: &mut Vec<WorkloadResult>,
) -> Result<(), Box<dyn std::error::Error>> {
    for (expression_name, expression, full_limit) in expressions {
        for (limit_name, limit, operations) in [
            ("limit-1", 1, iterations),
            ("limit-10", 10, iterations),
            ("limit-100", 100, iterations),
            ("limit-max", *full_limit, full_result_iterations),
        ] {
            let name = format!("candidate-{storage}-{expression_name}-{limit_name}");
            results.push(measure_query(&name, operations, |_| {
                engine.query("Phase0HotPath", expression, projection, limit)
            })?);
        }
    }
    Ok(())
}
