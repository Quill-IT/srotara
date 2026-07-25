use std::time::Instant;
use std::{fs, path::PathBuf};

use clap::Parser;
use hdrhistogram::Histogram;
use serde::Serialize;
use srotara_catalog::{
    Cardinality, Catalog, CollectionDefinition, ExpirationPolicy, FieldDefinition, ValueType,
};
use tempfile::tempdir;

#[derive(Debug, Parser)]
#[command(name = "catalog-load")]
struct Arguments {
    #[arg(long, default_value_t = 10_000)]
    collections: usize,
    #[arg(long, default_value_t = 250)]
    page_size: usize,
    #[arg(long)]
    output: Option<PathBuf>,
}

#[derive(Debug, Serialize)]
struct Report {
    benchmark: &'static str,
    collections: usize,
    batch_create_milliseconds: u128,
    restart_milliseconds: u128,
    list_operations: usize,
    get_operations: usize,
    get_latency_microseconds: Percentiles,
    catalog_generation: u64,
    mapped_bytes: u64,
    mapped_file_count: u64,
    active_manifest_file_bytes: u64,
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
    let temporary = tempdir()?;
    let definitions = (0..arguments.collections)
        .map(|index| definition(&format!("Collection{index:08}")))
        .collect::<Vec<_>>();

    let catalog = Catalog::open(temporary.path())?;
    let create_started = Instant::now();
    let report = catalog.reconcile(&definitions)?;
    let batch_create_milliseconds = create_started.elapsed().as_millis();
    if report.created.len() != arguments.collections {
        return Err("not all benchmark collections were created".into());
    }
    drop(catalog);

    let restart_started = Instant::now();
    let catalog = Catalog::open(temporary.path())?;
    let restart_milliseconds = restart_started.elapsed().as_millis();

    let mut list_operations = 0_usize;
    let mut page_token = None;
    let mut listed = 0_usize;
    loop {
        let page = catalog.list(arguments.page_size, page_token.as_deref())?;
        listed += page.collections.len();
        list_operations += 1;
        page_token = page.next_page_token;
        if page_token.is_none() {
            break;
        }
    }
    if listed != arguments.collections {
        return Err("catalog pagination count mismatch".into());
    }

    let mut histogram = Histogram::<u64>::new(3)?;
    for index in 0..arguments.collections {
        let started = Instant::now();
        let name = format!("Collection{index:08}");
        let descriptor = catalog.get(&name)?;
        if descriptor.name != name {
            return Err("catalog lookup mismatch".into());
        }
        histogram.record(
            u64::try_from(started.elapsed().as_micros())
                .unwrap_or(u64::MAX)
                .max(1),
        )?;
    }
    let status = catalog.storage_status()?;
    let report = Report {
        benchmark: "srotara-catalog-load-v1",
        collections: arguments.collections,
        batch_create_milliseconds,
        restart_milliseconds,
        list_operations,
        get_operations: arguments.collections,
        get_latency_microseconds: Percentiles {
            p50: histogram.value_at_quantile(0.50),
            p95: histogram.value_at_quantile(0.95),
            p99: histogram.value_at_quantile(0.99),
            p999: histogram.value_at_quantile(0.999),
            maximum: histogram.max(),
        },
        catalog_generation: status.catalog_generation,
        mapped_bytes: status.mapped_bytes,
        mapped_file_count: status.mapped_file_count,
        active_manifest_file_bytes: status.active_manifest_file_bytes,
    };
    let json = serde_json::to_vec_pretty(&report)?;
    if let Some(output) = arguments.output {
        fs::write(output, json)?;
    } else {
        println!("{}", String::from_utf8(json)?);
    }
    Ok(())
}

fn definition(name: &str) -> CollectionDefinition {
    CollectionDefinition {
        name: name.to_owned(),
        schema_version: 1,
        expiration: ExpirationPolicy::default(),
        fields: vec![FieldDefinition {
            name: "id".to_owned(),
            value_type: ValueType::String,
            cardinality: Cardinality::Scalar,
            key: true,
            index: None,
            nullable: None,
            precision: None,
            scale: None,
        }],
    }
}
