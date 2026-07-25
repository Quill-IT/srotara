use std::fs::{self, File};
use std::io::{BufWriter, Write};
use std::path::PathBuf;
use std::process::ExitCode;

use clap::Parser;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde::Serialize;
use thiserror::Error;

#[derive(Debug, Parser)]
#[command(name = "generate-dataset")]
struct Arguments {
    /// Number of flat JSON documents to generate.
    #[arg(long, default_value_t = 10_000)]
    records: u64,
    /// Fixed deterministic seed.
    #[arg(long, default_value_t = 20_260_725)]
    seed: u64,
    /// JSONL output path.
    #[arg(long)]
    output: PathBuf,
}

#[derive(Debug, Serialize)]
struct Document {
    key: String,
    category: String,
    score: i64,
    active: bool,
    timestamp_epoch_ms: i64,
    tags: Vec<String>,
    optional_note: Option<String>,
}

#[derive(Debug, Serialize)]
struct DatasetManifest {
    schema_version: u32,
    generator: &'static str,
    seed: u64,
    record_count: u64,
    category_cardinality: u64,
    expected_empty_array_count: u64,
    expected_null_count: u64,
}

#[derive(Debug, Error)]
enum GeneratorError {
    #[error("records must be between 1 and 100,000,000")]
    InvalidRecordCount,
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("dataset generation failed: {error}");
            ExitCode::from(1)
        }
    }
}

fn run() -> Result<(), GeneratorError> {
    let arguments = Arguments::parse();
    if !(1..=100_000_000).contains(&arguments.records) {
        return Err(GeneratorError::InvalidRecordCount);
    }
    if let Some(parent) = arguments.output.parent() {
        fs::create_dir_all(parent)?;
    }

    let mut rng = ChaCha8Rng::seed_from_u64(arguments.seed);
    let mut output = BufWriter::with_capacity(1024 * 1024, File::create(&arguments.output)?);
    let mut empty_arrays = 0_u64;
    let mut nulls = 0_u64;

    for id in 0..arguments.records {
        let tags = match id % 11 {
            0 => {
                empty_arrays += 1;
                Vec::new()
            }
            1 => vec!["repeated".to_owned(), "repeated".to_owned()],
            _ => vec![
                format!("tag-{}", rng.random_range(0..256)),
                format!("bucket-{}", id % 32),
            ],
        };
        let optional_note = if id % 13 == 0 {
            nulls += 1;
            None
        } else if id % 97 == 0 {
            Some("Unicode: Καλημέρα 世界 🚀".to_owned())
        } else {
            Some(format!("record-{id}"))
        };
        let document = Document {
            key: format!("doc-{id:020}"),
            category: format!("category-{}", id % 64),
            score: rng.random_range(-1_000_000..=1_000_000),
            active: id % 3 != 0,
            timestamp_epoch_ms: 1_700_000_000_000_i64 + i64::try_from(id).unwrap_or(i64::MAX),
            tags,
            optional_note,
        };
        serde_json::to_writer(&mut output, &document)?;
        output.write_all(b"\n")?;
    }
    output.flush()?;

    let manifest = DatasetManifest {
        schema_version: 1,
        generator: "srotara-phase0-flat-json-v1",
        seed: arguments.seed,
        record_count: arguments.records,
        category_cardinality: arguments.records.min(64),
        expected_empty_array_count: empty_arrays,
        expected_null_count: nulls,
    };
    let manifest_path = arguments.output.with_extension("manifest.json");
    fs::write(manifest_path, serde_json::to_vec_pretty(&manifest)?)?;
    Ok(())
}
