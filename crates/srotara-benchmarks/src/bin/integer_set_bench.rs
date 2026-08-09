use std::collections::HashSet;
use std::fs;
use std::hint::black_box;
use std::path::PathBuf;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use clap::Parser;
use hdrhistogram::Histogram;
use roaring::RoaringTreemap;
use serde::Serialize;

#[derive(Debug, Parser)]
#[command(name = "integer-set-bench")]
struct Arguments {
    /// Unique u64 values in each set.
    #[arg(long, default_value_t = 1_000_000)]
    values: usize,
    /// Mixed 50%-hit membership probes per representation.
    #[arg(long, default_value_t = 1_000_000)]
    probes: usize,
    /// Repeated 50%-overlap cardinality intersections.
    #[arg(long, default_value_t = 50)]
    intersections: usize,
    /// Optional JSON report path; stdout is always written.
    #[arg(long)]
    output: Option<PathBuf>,
}

#[derive(Debug, Serialize)]
struct Report {
    schema_version: u32,
    benchmark: &'static str,
    timestamp_epoch_seconds: u64,
    values_per_set: usize,
    probes_per_representation: usize,
    intersections_per_representation: usize,
    scenarios: Vec<ScenarioResult>,
}

#[derive(Debug, Serialize)]
struct ScenarioResult {
    name: &'static str,
    stride: u64,
    maximum_value: u64,
    hash_set: RepresentationResult,
    roaring_treemap: RepresentationResult,
}

#[derive(Debug, Serialize)]
struct RepresentationResult {
    build: BuildResult,
    membership: OperationResult,
    intersection_cardinality: OperationResult,
}

#[derive(Debug, Serialize)]
struct BuildResult {
    values: usize,
    values_per_second: f64,
    hash_capacity: Option<usize>,
    serialized_bytes: Option<usize>,
}

#[derive(Debug, Serialize)]
struct OperationResult {
    operations: usize,
    operations_per_second: f64,
    latency_nanoseconds: Latency,
    checksum: u64,
}

#[derive(Debug, Serialize)]
struct Latency {
    p50: u64,
    p95: u64,
    p99: u64,
    p999: u64,
    maximum: u64,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arguments = Arguments::parse();
    if arguments.values < 2 || arguments.probes == 0 || arguments.intersections == 0 {
        return Err(
            "values must be at least two; probes and intersections must be positive".into(),
        );
    }
    let maximum_ordinal = u64::try_from(arguments.values)?
        .checked_add(u64::try_from(arguments.values / 2)?)
        .ok_or("value count overflow")?;
    if maximum_ordinal > u64::MAX / 1_024 {
        return Err("value count is too large for the sparse scenario".into());
    }

    let scenarios = vec![
        scenario("dense-sequential", 1, &arguments)?,
        scenario("sparse-stride-1024", 1_024, &arguments)?,
    ];
    let report = Report {
        schema_version: 1,
        benchmark: "srotara-integer-set-hash-vs-roaring-v1",
        timestamp_epoch_seconds: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs(),
        values_per_set: arguments.values,
        probes_per_representation: arguments.probes,
        intersections_per_representation: arguments.intersections,
        scenarios,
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

fn scenario(
    name: &'static str,
    stride: u64,
    arguments: &Arguments,
) -> Result<ScenarioResult, Box<dyn std::error::Error>> {
    let (hash_set, hash_build) = build_hash_set(arguments.values, stride)?;
    let (roaring, roaring_build) = build_roaring(arguments.values, stride)?;
    let probes = probes(arguments.values, arguments.probes, stride)?;
    let hash_membership = measure(arguments.probes, |index| {
        u64::from(hash_set.contains(black_box(&probes[index])))
    })?;
    let roaring_membership = measure(arguments.probes, |index| {
        u64::from(roaring.contains(black_box(probes[index])))
    })?;

    let second_hash = hash_set_from_range(arguments.values / 2, arguments.values, stride)?;
    let second_roaring = roaring_from_range(arguments.values / 2, arguments.values, stride)?;
    let hash_intersection = measure(arguments.intersections, |_| {
        u64::try_from(hash_set.intersection(&second_hash).count()).unwrap_or(u64::MAX)
    })?;
    let roaring_intersection = measure(arguments.intersections, |_| {
        roaring.intersection_len(&second_roaring)
    })?;
    if hash_intersection.checksum != roaring_intersection.checksum {
        return Err("intersection representations returned different results".into());
    }

    Ok(ScenarioResult {
        name,
        stride,
        maximum_value: value_at(arguments.values.saturating_sub(1), stride)?,
        hash_set: RepresentationResult {
            build: hash_build,
            membership: hash_membership,
            intersection_cardinality: hash_intersection,
        },
        roaring_treemap: RepresentationResult {
            build: roaring_build,
            membership: roaring_membership,
            intersection_cardinality: roaring_intersection,
        },
    })
}

fn build_hash_set(
    values: usize,
    stride: u64,
) -> Result<(HashSet<u64>, BuildResult), Box<dyn std::error::Error>> {
    let started = Instant::now();
    let mut set = HashSet::with_capacity(values);
    for ordinal in 0..values {
        set.insert(value_at(ordinal, stride)?);
    }
    let elapsed = started.elapsed().as_secs_f64().max(f64::EPSILON);
    let capacity = set.capacity();
    Ok((
        set,
        BuildResult {
            values,
            values_per_second: values as f64 / elapsed,
            hash_capacity: Some(capacity),
            serialized_bytes: None,
        },
    ))
}

fn build_roaring(
    values: usize,
    stride: u64,
) -> Result<(RoaringTreemap, BuildResult), Box<dyn std::error::Error>> {
    let started = Instant::now();
    let mut set = RoaringTreemap::new();
    for ordinal in 0..values {
        set.insert(value_at(ordinal, stride)?);
    }
    let elapsed = started.elapsed().as_secs_f64().max(f64::EPSILON);
    let serialized_bytes = set.serialized_size();
    Ok((
        set,
        BuildResult {
            values,
            values_per_second: values as f64 / elapsed,
            hash_capacity: None,
            serialized_bytes: Some(serialized_bytes),
        },
    ))
}

fn hash_set_from_range(
    start: usize,
    values: usize,
    stride: u64,
) -> Result<HashSet<u64>, Box<dyn std::error::Error>> {
    let mut set = HashSet::with_capacity(values);
    for ordinal in start..start.saturating_add(values) {
        set.insert(value_at(ordinal, stride)?);
    }
    Ok(set)
}

fn roaring_from_range(
    start: usize,
    values: usize,
    stride: u64,
) -> Result<RoaringTreemap, Box<dyn std::error::Error>> {
    let mut set = RoaringTreemap::new();
    for ordinal in start..start.saturating_add(values) {
        set.insert(value_at(ordinal, stride)?);
    }
    Ok(set)
}

fn probes(
    values: usize,
    count: usize,
    stride: u64,
) -> Result<Vec<u64>, Box<dyn std::error::Error>> {
    let mut probes = Vec::with_capacity(count);
    for index in 0..count {
        let ordinal = mixed_ordinal(index, values);
        let value = if index & 1 == 0 {
            value_at(ordinal, stride)?
        } else if stride == 1 {
            value_at(values.saturating_add(ordinal), stride)?
        } else {
            value_at(ordinal, stride)?
                .checked_add(1)
                .ok_or("probe overflow")?
        };
        probes.push(value);
    }
    Ok(probes)
}

fn mixed_ordinal(index: usize, values: usize) -> usize {
    index
        .wrapping_mul(1_140_071_481_932_319_849_usize)
        .wrapping_add(12_820_163)
        % values
}

fn value_at(ordinal: usize, stride: u64) -> Result<u64, Box<dyn std::error::Error>> {
    Ok(u64::try_from(ordinal)?
        .checked_mul(stride)
        .ok_or("value overflow")?)
}

fn measure<F>(
    operations: usize,
    mut operation: F,
) -> Result<OperationResult, hdrhistogram::CreationError>
where
    F: FnMut(usize) -> u64,
{
    let mut histogram = Histogram::<u64>::new_with_bounds(1, 60_000_000_000, 3)?;
    let started = Instant::now();
    let mut checksum = 0_u64;
    for index in 0..operations {
        let operation_started = Instant::now();
        checksum = checksum.wrapping_add(black_box(operation(index)));
        let elapsed = u64::try_from(operation_started.elapsed().as_nanos()).unwrap_or(u64::MAX);
        histogram.saturating_record(elapsed.max(1));
    }
    let duration = started.elapsed().as_secs_f64().max(f64::EPSILON);
    Ok(OperationResult {
        operations,
        operations_per_second: operations as f64 / duration,
        latency_nanoseconds: Latency {
            p50: histogram.value_at_quantile(0.50),
            p95: histogram.value_at_quantile(0.95),
            p99: histogram.value_at_quantile(0.99),
            p999: histogram.value_at_quantile(0.999),
            maximum: histogram.max(),
        },
        checksum,
    })
}
