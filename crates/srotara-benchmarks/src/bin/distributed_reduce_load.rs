use std::error::Error;
use std::time::Instant;

use clap::Parser;
use hdrhistogram::Histogram;
use serde_json::json;
use srotara_cluster::{PartitionRow, reduce_page};
use uuid::Uuid;

#[derive(Debug, Parser)]
struct Arguments {
    #[arg(long, default_value_t = 256)]
    partitions: u32,
    #[arg(long, default_value_t = 101)]
    rows_per_partition: u64,
    #[arg(long, default_value_t = 100)]
    limit: usize,
    #[arg(long, default_value_t = 1_000)]
    iterations: u64,
}

fn main() -> Result<(), Box<dyn Error>> {
    let arguments = Arguments::parse();
    if arguments.partitions == 0
        || arguments.rows_per_partition == 0
        || arguments.limit == 0
        || arguments.iterations == 0
    {
        return Err("all benchmark bounds must be positive".into());
    }
    let pages = (0..arguments.partitions)
        .map(|partition_id| {
            (1..=arguments.rows_per_partition)
                .map(|document_id| PartitionRow {
                    partition_id,
                    document_id,
                    value: document_id.to_le_bytes(),
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let input_rows = u64::from(arguments.partitions).saturating_mul(arguments.rows_per_partition);
    let mut latency = Histogram::<u64>::new_with_max(60_000_000, 3)?;
    let started = Instant::now();
    for _ in 0..arguments.iterations {
        let iteration_started = Instant::now();
        let reduced = reduce_page(
            Uuid::from_u128(1),
            1,
            pages.clone(),
            arguments.limit,
            None,
            b"distributed-reduce-load-key",
        )?;
        if reduced.rows.len() != arguments.limit.min(input_rows as usize) {
            return Err("reducer returned an unexpected row count".into());
        }
        latency
            .record(u64::try_from(iteration_started.elapsed().as_micros()).unwrap_or(u64::MAX))?;
    }
    let elapsed = started.elapsed();
    println!(
        "{}",
        serde_json::to_string(&json!({
            "benchmark": "distributed-reduce-load",
            "partitions": arguments.partitions,
            "rows_per_partition": arguments.rows_per_partition,
            "input_rows_per_iteration": input_rows,
            "limit": arguments.limit,
            "iterations": arguments.iterations,
            "elapsed_seconds": elapsed.as_secs_f64(),
            "iterations_per_second": arguments.iterations as f64 / elapsed.as_secs_f64(),
            "latency_micros": {
                "p50": latency.value_at_quantile(0.50),
                "p95": latency.value_at_quantile(0.95),
                "p99": latency.value_at_quantile(0.99),
                "p999": latency.value_at_quantile(0.999),
                "max": latency.max(),
            }
        }))?
    );
    Ok(())
}
