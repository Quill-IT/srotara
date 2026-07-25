use std::collections::hash_map::DefaultHasher;
use std::fs;
use std::hash::{Hash, Hasher};
use std::path::PathBuf;
use std::time::Instant;

use clap::Parser;
use rand::{RngCore, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde::Serialize;
use xxhash_rust::xxh3::xxh3_64_with_seed;

#[derive(Debug, Parser)]
#[command(name = "primary-layout-bench")]
struct Arguments {
    #[arg(long, default_value_t = 1_000_000)]
    keys: usize,
    #[arg(long, default_value_t = 20_260_725)]
    seed: u64,
    #[arg(long)]
    output: Option<PathBuf>,
}

#[derive(Debug, Serialize)]
struct Report {
    benchmark: &'static str,
    keys: usize,
    seed: u64,
    hash_results: Vec<HashResult>,
    probing_results: Vec<ProbeResult>,
    selected: Selection,
}

#[derive(Debug, Serialize)]
struct HashResult {
    algorithm: &'static str,
    operations_per_second: f64,
    checksum: u64,
}

#[derive(Debug, Serialize)]
struct ProbeResult {
    strategy: &'static str,
    load_factor: f64,
    average_probe_count: f64,
    maximum_probe_count: usize,
    insertions_per_second: f64,
}

#[derive(Debug, Serialize)]
struct Selection {
    algorithm: &'static str,
    algorithm_version: &'static str,
    seed_encoding: &'static str,
    probing: &'static str,
    slot_bytes: u32,
    maximum_load_factor: f64,
    maximum_probe_count: u32,
    block_bytes: u32,
    alignment_bytes: u32,
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let arguments = Arguments::parse();
    let keys = generate_keys(arguments.keys, arguments.seed);
    let hash_results = vec![
        hash_benchmark("XXH3-64-v0.8", &keys, |key| {
            xxh3_64_with_seed(key, arguments.seed)
        }),
        hash_benchmark("FNV1A-64", &keys, fnv1a),
        hash_benchmark("SipHash-DefaultHasher", &keys, siphash),
    ];
    let probing_results = [0.70, 0.80, 0.85, 0.90]
        .into_iter()
        .map(|load_factor| probe_benchmark(&keys, arguments.seed, load_factor))
        .collect();
    let report = Report {
        benchmark: "srotara-primary-layout-v1",
        keys: arguments.keys,
        seed: arguments.seed,
        hash_results,
        probing_results,
        selected: Selection {
            algorithm: "XXH3-64",
            algorithm_version: "xxHash 0.8 stable output",
            seed_encoding: "first 8 bytes of SHA-256(collection_id || 'primary-v1'), little-endian",
            probing: "linear open addressing with full-key verification",
            slot_bytes: 32,
            maximum_load_factor: 0.70,
            maximum_probe_count: 64,
            block_bytes: 65_536,
            alignment_bytes: 8,
        },
    };
    let json = serde_json::to_vec_pretty(&report)?;
    if let Some(output) = arguments.output {
        fs::write(output, json)?;
    } else {
        println!("{}", String::from_utf8(json)?);
    }
    Ok(())
}

fn generate_keys(count: usize, seed: u64) -> Vec<[u8; 24]> {
    let mut random = ChaCha8Rng::seed_from_u64(seed);
    (0..count)
        .map(|_| {
            let mut key = [0_u8; 24];
            random.fill_bytes(&mut key);
            key
        })
        .collect()
}

fn hash_benchmark<F>(name: &'static str, keys: &[[u8; 24]], hash: F) -> HashResult
where
    F: Fn(&[u8]) -> u64,
{
    let started = Instant::now();
    let checksum = keys
        .iter()
        .fold(0_u64, |accumulator, key| accumulator ^ hash(key));
    let elapsed = started.elapsed().as_secs_f64().max(f64::EPSILON);
    HashResult {
        algorithm: name,
        operations_per_second: keys.len() as f64 / elapsed,
        checksum,
    }
}

fn probe_benchmark(keys: &[[u8; 24]], seed: u64, load_factor: f64) -> ProbeResult {
    let capacity = keys.len().next_power_of_two().max(2);
    let insertion_count = ((capacity as f64 * load_factor).floor() as usize).min(keys.len());
    let mut slots = vec![None; capacity];
    let mask = capacity - 1;
    let started = Instant::now();
    let mut total_probes = 0_u64;
    let mut maximum_probe_count = 0_usize;
    for key in keys.iter().take(insertion_count) {
        let hash = xxh3_64_with_seed(key, seed);
        let mut slot = hash as usize & mask;
        let mut probes = 1_usize;
        while slots[slot].is_some() {
            slot = (slot + 1) & mask;
            probes += 1;
        }
        slots[slot] = Some(hash);
        total_probes += probes as u64;
        maximum_probe_count = maximum_probe_count.max(probes);
    }
    let elapsed = started.elapsed().as_secs_f64().max(f64::EPSILON);
    ProbeResult {
        strategy: "linear",
        load_factor,
        average_probe_count: total_probes as f64 / insertion_count.max(1) as f64,
        maximum_probe_count,
        insertions_per_second: insertion_count as f64 / elapsed,
    }
}

fn fnv1a(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(0x0000_0100_0000_01b3)
    })
}

fn siphash(bytes: &[u8]) -> u64 {
    let mut hasher = DefaultHasher::new();
    bytes.hash(&mut hasher);
    hasher.finish()
}
