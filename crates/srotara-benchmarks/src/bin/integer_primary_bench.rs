use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::hint::black_box;
use std::path::PathBuf;
use std::time::Instant;

use clap::Parser;
use serde::Serialize;

#[derive(Debug, Parser)]
#[command(name = "integer-primary-bench")]
struct Arguments {
    #[arg(long, default_value_t = 1_000_000)]
    keys: usize,
    #[arg(long, default_value_t = 5_000_000)]
    probes: usize,
    #[arg(long)]
    output: Option<PathBuf>,
}

#[derive(Serialize)]
struct Report {
    schema_version: u32,
    benchmark: &'static str,
    keys: usize,
    probes: usize,
    dense: Scenario,
    sparse: Scenario,
    selection: &'static str,
}

#[derive(Serialize)]
struct Scenario {
    stride: i64,
    span: u64,
    density: f64,
    hash: ResultRow,
    btree: ResultRow,
    direct: Option<ResultRow>,
    adaptive_choice: &'static str,
}

#[derive(Serialize)]
struct ResultRow {
    build_operations_per_second: f64,
    lookup_operations_per_second: f64,
    estimated_payload_bytes: u64,
    checksum: u64,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arguments = Arguments::parse();
    if arguments.keys == 0 || arguments.probes == 0 {
        return Err("keys and probes must be positive".into());
    }
    let dense = scenario(arguments.keys, arguments.probes, 1)?;
    let sparse = scenario(arguments.keys, arguments.probes, 1_024)?;
    let report = Report {
        schema_version: 1,
        benchmark: "integer-primary-hash-btree-direct-v1",
        keys: arguments.keys,
        probes: arguments.probes,
        dense,
        sparse,
        selection: "direct only when span <= 2 * live keys and checked allocation is within the mapped-index budget; otherwise V1 hash",
    };
    let encoded = serde_json::to_string_pretty(&report)?;
    println!("{encoded}");
    if let Some(output) = arguments.output {
        if let Some(parent) = output.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(output, format!("{encoded}\n"))?;
    }
    Ok(())
}

fn scenario(
    keys: usize,
    probes: usize,
    stride: i64,
) -> Result<Scenario, Box<dyn std::error::Error>> {
    let span = u64::try_from(keys)?
        .checked_mul(u64::try_from(stride)?)
        .ok_or("span overflow")?;
    let density = keys as f64 / span as f64;

    let started = Instant::now();
    let mut hash = HashMap::with_capacity(keys);
    for ordinal in 0..keys {
        hash.insert(key(ordinal, stride)?, u64::try_from(ordinal)?);
    }
    let hash_build = keys as f64 / started.elapsed().as_secs_f64().max(f64::EPSILON);
    let (hash_lookup, hash_checksum) = lookup(probes, keys, stride, |key| hash.get(&key).copied());

    let started = Instant::now();
    let mut btree = BTreeMap::new();
    for ordinal in 0..keys {
        btree.insert(key(ordinal, stride)?, u64::try_from(ordinal)?);
    }
    let btree_build = keys as f64 / started.elapsed().as_secs_f64().max(f64::EPSILON);
    let (btree_lookup, btree_checksum) =
        lookup(probes, keys, stride, |key| btree.get(&key).copied());
    if hash_checksum != btree_checksum {
        return Err("map implementations disagreed".into());
    }

    let direct = if density >= 0.5 {
        let started = Instant::now();
        let mut slots = vec![None; usize::try_from(span)?];
        for (ordinal, slot) in slots.iter_mut().enumerate().take(keys) {
            *slot = Some(u64::try_from(ordinal)?);
        }
        let build = keys as f64 / started.elapsed().as_secs_f64().max(f64::EPSILON);
        let (lookup, checksum) = lookup(probes, keys, stride, |candidate| {
            let offset = candidate.checked_sub(1)?;
            if offset % stride != 0 {
                return None;
            }
            let ordinal = offset.checked_div(stride)?;
            usize::try_from(ordinal)
                .ok()
                .and_then(|index| slots.get(index))
                .copied()
                .flatten()
        });
        if checksum != hash_checksum {
            return Err("direct implementation disagreed".into());
        }
        Some(ResultRow {
            build_operations_per_second: build,
            lookup_operations_per_second: lookup,
            estimated_payload_bytes: span.saturating_mul(16),
            checksum,
        })
    } else {
        None
    };

    Ok(Scenario {
        stride,
        span,
        density,
        hash: ResultRow {
            build_operations_per_second: hash_build,
            lookup_operations_per_second: hash_lookup,
            estimated_payload_bytes: u64::try_from(hash.capacity())?.saturating_mul(32),
            checksum: hash_checksum,
        },
        btree: ResultRow {
            build_operations_per_second: btree_build,
            lookup_operations_per_second: btree_lookup,
            estimated_payload_bytes: u64::try_from(keys)?.saturating_mul(40),
            checksum: btree_checksum,
        },
        direct,
        adaptive_choice: if density >= 0.5 { "direct" } else { "hash" },
    })
}

fn lookup<F>(probes: usize, keys: usize, stride: i64, mut find: F) -> (f64, u64)
where
    F: FnMut(i64) -> Option<u64>,
{
    let started = Instant::now();
    let mut checksum = 0_u64;
    for probe in 0..probes {
        let ordinal = probe.wrapping_mul(1_103_515_243).wrapping_add(12_345) % keys;
        let candidate = if probe & 1 == 0 {
            key(ordinal, stride).unwrap_or(i64::MAX)
        } else {
            key(ordinal, stride)
                .unwrap_or(i64::MAX)
                .saturating_add(if stride == 1 {
                    i64::try_from(keys).unwrap_or(i64::MAX)
                } else {
                    1
                })
        };
        checksum ^= black_box(find(black_box(candidate))).unwrap_or(u64::MAX);
    }
    (
        probes as f64 / started.elapsed().as_secs_f64().max(f64::EPSILON),
        checksum,
    )
}

fn key(ordinal: usize, stride: i64) -> Result<i64, std::num::TryFromIntError> {
    i64::try_from(ordinal).map(|ordinal| ordinal.saturating_mul(stride).saturating_add(1))
}
