use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Parser;
use hdrhistogram::Histogram;
use serde::Serialize;
use sha2::{Digest, Sha256};
use srotara_functions::{
    AbiCardinality, AbiEntry, AbiValueType, ExecutionLimits, FunctionError, RegisteredPredicate,
    SandboxRuntime, encode_input_frame,
};

#[derive(Debug, Parser)]
#[command(name = "wasm-predicate-load")]
struct Arguments {
    /// Candidate rows evaluated in each iteration.
    #[arg(long, default_value_t = 100_000)]
    candidates: usize,
    /// Complete repetitions over the candidate set.
    #[arg(long, default_value_t = 3)]
    iterations: usize,
    /// Independently compiled module count used round-robin.
    #[arg(long, default_value_t = 8)]
    modules: usize,
    /// Concurrent benchmark workers and Wasm instance ceiling.
    #[arg(long, default_value_t = 4)]
    concurrency: usize,
    /// Every Nth invocation uses a trapping module; zero disables the hostile mix.
    #[arg(long, default_value_t = 0)]
    trap_every: usize,
    /// Optional JSON output path; stdout is always written.
    #[arg(long)]
    output: Option<PathBuf>,
}

#[derive(Debug, Serialize)]
struct Report {
    schema_version: u32,
    benchmark: &'static str,
    candidates: usize,
    iterations: usize,
    modules: usize,
    concurrency: usize,
    trap_every: usize,
    native: Measurement,
    wasm: Measurement,
    wasm_overhead_ratio: f64,
    wasm_fuel_used: u64,
    wasm_traps: u64,
    wasm_timeouts: u64,
    wasm_admission_rejections: u64,
}

#[derive(Debug, Serialize)]
struct Measurement {
    calls: u64,
    matches: u64,
    expected_traps: u64,
    unexpected_errors: u64,
    elapsed_seconds: f64,
    calls_per_second: f64,
    latency_microseconds: Percentiles,
}

#[derive(Debug, Serialize)]
struct Percentiles {
    p50: u64,
    p95: u64,
    p99: u64,
    p999: u64,
    maximum: u64,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arguments = Arguments::parse();
    if arguments.candidates == 0
        || arguments.candidates > 10_000_000
        || arguments.iterations == 0
        || arguments.iterations > 1_000
        || arguments.modules == 0
        || arguments.modules > 1_024
        || arguments.concurrency == 0
        || arguments.concurrency > 1_024
    {
        return Err("benchmark bounds are invalid".into());
    }
    let total = arguments
        .candidates
        .checked_mul(arguments.iterations)
        .ok_or("benchmark call count overflow")?;
    let native = native_measurement(total)?;
    let runtime = SandboxRuntime::new(arguments.concurrency)?;
    let valid_bytes = valid_module()?;
    let trap_bytes = trap_module()?;
    let limits = ExecutionLimits {
        fuel: 100_000,
        wall_time: Duration::from_millis(10),
        candidate_count: arguments.candidates,
        ..ExecutionLimits::default()
    };
    let valid = (0..arguments.modules)
        .map(|_| {
            RegisteredPredicate::register_with_runtime(
                Arc::clone(&runtime),
                &valid_bytes,
                Sha256::digest(&valid_bytes).into(),
                limits,
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    let trap = RegisteredPredicate::register_with_runtime(
        runtime,
        &trap_bytes,
        Sha256::digest(&trap_bytes).into(),
        limits,
    )?;
    let wasm = wasm_measurement(
        total,
        arguments.concurrency,
        arguments.trap_every,
        &valid,
        &trap,
    )?;
    let snapshots = valid
        .iter()
        .map(|predicate| predicate.metrics().snapshot())
        .chain(std::iter::once(trap.metrics().snapshot()))
        .collect::<Vec<_>>();
    let report = Report {
        schema_version: 1,
        benchmark: "srotara-phase8-wasm-predicate-v1",
        candidates: arguments.candidates,
        iterations: arguments.iterations,
        modules: arguments.modules,
        concurrency: arguments.concurrency,
        trap_every: arguments.trap_every,
        wasm_overhead_ratio: native.calls_per_second / wasm.calls_per_second.max(f64::EPSILON),
        native,
        wasm,
        wasm_fuel_used: snapshots.iter().map(|value| value.fuel_used).sum(),
        wasm_traps: snapshots.iter().map(|value| value.traps).sum(),
        wasm_timeouts: snapshots.iter().map(|value| value.timeouts).sum(),
        wasm_admission_rejections: snapshots.iter().map(|value| value.rejected).sum(),
    };
    let json = serde_json::to_string_pretty(&report)?;
    println!("{json}");
    if let Some(path) = arguments.output {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(path, format!("{json}\n"))?;
    }
    Ok(())
}

fn native_measurement(total: usize) -> Result<Measurement, Box<dyn std::error::Error>> {
    let mut histogram = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3)?;
    let started = Instant::now();
    let mut matches = 0_u64;
    for candidate in 0..total {
        let call = Instant::now();
        matches = matches.saturating_add(u64::from(candidate as i64 >= 18));
        histogram.record(
            call.elapsed()
                .as_micros()
                .try_into()
                .unwrap_or(u64::MAX)
                .max(1),
        )?;
    }
    Ok(measurement(
        total,
        matches,
        0,
        0,
        started.elapsed(),
        &histogram,
    ))
}

fn wasm_measurement(
    total: usize,
    concurrency: usize,
    trap_every: usize,
    valid: &[RegisteredPredicate],
    trap: &RegisteredPredicate,
) -> Result<Measurement, Box<dyn std::error::Error>> {
    let started = Instant::now();
    let mut workers = Vec::new();
    for worker in 0..concurrency {
        let valid = valid.to_vec();
        let trap = trap.clone();
        workers.push(std::thread::spawn(move || {
            let mut histogram =
                Histogram::<u64>::new_with_bounds(1, 60_000_000, 3).expect("histogram bounds");
            let mut calls = 0_usize;
            let mut matches = 0_u64;
            let mut expected_traps = 0_u64;
            let mut errors = 0_u64;
            for candidate in (worker..total).step_by(concurrency) {
                let value = (candidate as i64).to_le_bytes();
                let frame = encode_input_frame(
                    &[AbiEntry {
                        id: 1,
                        value_type: AbiValueType::Int64,
                        cardinality: AbiCardinality::Scalar,
                        value: Some(&value),
                    }],
                    &[],
                    1_024,
                )
                .expect("bounded benchmark frame");
                let hostile = trap_every != 0 && candidate % trap_every == 0;
                let predicate = if hostile {
                    &trap
                } else {
                    &valid[candidate % valid.len()]
                };
                let call = Instant::now();
                let result = predicate.execute(&frame);
                histogram
                    .record(
                        call.elapsed()
                            .as_micros()
                            .try_into()
                            .unwrap_or(u64::MAX)
                            .max(1),
                    )
                    .expect("record latency");
                calls += 1;
                match result {
                    Ok(value) => matches = matches.saturating_add(u64::from(value)),
                    Err(FunctionError::ExecutionFailed) if hostile => {
                        expected_traps = expected_traps.saturating_add(1);
                    }
                    Err(_) => errors = errors.saturating_add(1),
                }
            }
            (calls, matches, expected_traps, errors, histogram)
        }));
    }
    let mut histogram = Histogram::<u64>::new_with_bounds(1, 60_000_000, 3)?;
    let mut calls = 0_usize;
    let mut matches = 0_u64;
    let mut expected_traps = 0_u64;
    let mut errors = 0_u64;
    for worker in workers {
        let result = worker.join().map_err(|_| "benchmark worker panicked")?;
        calls += result.0;
        matches = matches.saturating_add(result.1);
        expected_traps = expected_traps.saturating_add(result.2);
        errors = errors.saturating_add(result.3);
        histogram.add(&result.4)?;
    }
    Ok(measurement(
        calls,
        matches,
        expected_traps,
        errors,
        started.elapsed(),
        &histogram,
    ))
}

fn measurement(
    calls: usize,
    matches: u64,
    expected_traps: u64,
    errors: u64,
    elapsed: Duration,
    histogram: &Histogram<u64>,
) -> Measurement {
    Measurement {
        calls: calls.try_into().unwrap_or(u64::MAX),
        matches,
        expected_traps,
        unexpected_errors: errors,
        elapsed_seconds: elapsed.as_secs_f64(),
        calls_per_second: calls as f64 / elapsed.as_secs_f64().max(f64::EPSILON),
        latency_microseconds: Percentiles {
            p50: histogram.value_at_quantile(0.50),
            p95: histogram.value_at_quantile(0.95),
            p99: histogram.value_at_quantile(0.99),
            p999: histogram.value_at_quantile(0.999),
            maximum: histogram.max(),
        },
    }
}

fn valid_module() -> Result<Vec<u8>, wat::Error> {
    wat::parse_str(
        r#"(module (memory (export "memory") 1 1)
            (func (export "srotara_predicate_v1") (param $frame i32) (param i32) (result i32)
                local.get $frame local.get $frame i32.const 40 i32.add i32.load i32.add
                i64.load i64.const 18 i64.ge_s))"#,
    )
}

fn trap_module() -> Result<Vec<u8>, wat::Error> {
    wat::parse_str(
        r#"(module (memory (export "memory") 1 1)
            (func (export "srotara_predicate_v1") (param i32 i32) (result i32)
                unreachable))"#,
    )
}
