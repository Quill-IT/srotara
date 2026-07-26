# Phase 5 Verification

Phase 5 implements bounded correlated parallel query execution through a public gRPC
server-streaming API and a generated-client companion that reconstructs validated query-ID maps.

## Delivered behavior

- `ExecuteQueryBatch` accepts up to the configured number of uniquely identified independent
  queries and streams results in completion order.
- Per-batch and process-wide fair bounds cap parallel work. Pending items stay in a bounded logical
  queue and ordinary unary queries remain outside the batch semaphore.
- Each query result is split into configured document chunks with contiguous zero-based sequence
  numbers and one final completion marker. Independently completed query workers may interleave
  chunks through the bounded response channel; correlation and reconstruction never depend on
  arrival order.
- Missing/invalid item queries become typed sibling errors. Invalid batch/query IDs, duplicate IDs
  or deduplication keys, oversized batches, parallelism overflow, and invalid timeouts fail
  admission predictably.
- Item deadlines cover scheduling plus execution. Client disconnect closes the response channel,
  aborts pending asynchronous tasks, and discards late results.
- Retry metadata includes the caller's deduplication key and a stable SHA-256 fingerprint of the
  encoded query. `clients/python/batch_driver.py` validates correlation, sequence, completion, and
  fingerprint consistency while building a result map.
- Aggregate batch/item/failure/in-flight metrics are exposed without high-cardinality labels.

## Test gates

The full Phase 5 gate remains:

```text
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --locked
cargo check --manifest-path fuzz/Cargo.toml --bins --locked
cargo deny check
```

Real-process integration tests load isolated datasets and validate selective-before-wide
completion, chunk reconstruction, empty results, per-item errors, unary/batch equivalence,
deduplication metadata, missing/duplicate/oversized identity admission failures, deadlines,
disconnect cleanup, unary and ingestion fairness, and bounded aggregate metrics. Existing
lifecycle, catalog, record, corruption, equality, range, TTL, residual, and pagination tests
remain mandatory.

## Load gate

`clients/python/batch_query_load.py` starts a release server, loads through public streaming gRPC,
then executes fixed-seed batches mixing unique equality and random ranges. Every query is
reconstructed by the driver helper and compared with its independent expected cardinality. The
gate records query throughput, batch p50/p95/p99/p99.9, RSS, and item/query errors.

Native Windows x64 and Linux x64 CI each load 10,000 documents and exercise batch sizes 1, 2, 8,
32, and 128 on every phase branch and on `main`. Sampled requests are executed through both the
batch and unary APIs and their cardinalities are compared. The qualification profile uses one
million documents and 1,000 batches of 32 queries.

The Windows x64 qualification completed with:

- 1,000,000 documents;
- 1,000 batches and 32,000 independently validated queries;
- 712.85 queries/second;
- batch latency of 44.677 ms p50, 60.039 ms p99, and 73.323 ms p99.9;
- 450,736,128 bytes RSS after the run; and
- zero item errors and zero query/cardinality errors.

The machine-readable evidence is
`benchmark-results/phase-5-million-query-batch-windows-local.json`.

## Phase boundary

Phase 5 is local-server parallel execution. Immutable-generation compaction, stale-index removal,
manifest retirement, and mapped-file reclamation begin in Phase 6. Cluster fan-out/reduce reuses
this envelope in Phase 9.
