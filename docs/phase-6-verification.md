# Phase 6 Verification

Phase 6 completes mmap-native generation compaction, manifest recovery, secondary quarantine and
rebuild, disk-headroom enforcement, and public storage-maintenance operations.

## Delivered behavior

- Full live-set compaction rebuilds records, primary hash indexes, document tables, equality/null
  dictionaries and postings, and sorted range runs while removing tombstones, expired records, and
  stale versions.
- Checksummed storage manifests bind authoritative and secondary bundles by SHA-256 and identify the
  active recovery generation. Startup selects only a complete published manifest.
- Readers retain a shared generation view during the long rewrite. Manifest replacement and file
  retirement wait for those readers; only mutations pause.
- Background policy and public asynchronous gRPC operations support flush, compact, rebuild, and
  operation-status polling under one global maintenance admission permit.
- Configurable generation/input triggers, secondary-builder heap admission, I/O throttling, CPU
  yielding, minimum free space, and emergency reserve bound maintenance.
- Orphan immutable files, obsolete recovery logs, random mutable deltas, and old storage manifests
  are discovered and reclaimed. Deletion failures are visible and retryable without making healthy
  writes unavailable.
- Secondary checksum or digest failure quarantines equality/range queries while primary reads
  continue. Online rebuild derives indexes from records. Primary, record, recovery, storage
  manifest, and catalog corruption fail closed.
- Fault injection covers flush and rename boundaries for every compaction output and the storage
  manifest.

## Integration gates

The real server is started with an isolated dataset for every test. The Phase 6 suite validates:

- deterministic overwrite/delete/query oracles before and after compaction and restart;
- flush, automatic/admin compaction, rebuild, and operation status;
- concurrent readers during a throttled rewrite and safe old-mapping retirement;
- all four publication boundaries for record, primary, document-table, dictionary, posting, range,
  and storage-manifest files;
- orphan recovery and repeated idempotent restart;
- secondary corruption quarantine plus online rebuild;
- authoritative primary corruption before readiness;
- injected deletion failure, visible pending reclamation, continued writes, and restart retry; and
- disk high-water read-only transition, primary-read availability, typed errors, and recovery.

The complete local and hosted gate is:

```text
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features --locked -- -D warnings
cargo test --workspace --locked
cargo check --manifest-path fuzz/Cargo.toml --bins --locked
cargo deny check
python clients/python/maintenance_load.py ...
```

Windows x64 and Linux x64 native jobs run the same driver-based integration and load gates before
packaging.

## Load and soak gates

`clients/python/maintenance_load.py` starts a release server, streams a deterministic dataset,
executes a fixed mutation oracle, and then mixes concurrent equality reads and writes with
compaction. It records baseline/maintenance p99 and p99.9, RSS, file count, data bytes, bytes
reclaimed, manifest/generation state, pending reclamation, and recovery time. Results and
concurrent writes are checked again after restart.

The per-branch native gate uses 10,000 records and 1,000 mutations. Foreground p99 uses the same
query concurrency before and during maintenance. The review threshold is 25% with a 5 ms absolute
allowance for sub-millisecond/noisy runner samples.

The scheduled/manual nightly profile defaults to one million records, ten million reference-model
mutations, eight query workers, repeated concurrent compactions, and a 24-hour soak. Its latency
sample is capped at one million observations while writes cycle over 5,000 keys, keeping the
driver's own memory and live-data growth bounded.

The Windows x64 local native gate completed with 10,000 records, 1,000 deterministic mutations,
zero item/oracle/storage errors, 1,056,984 bytes reclaimed, zero pending files, 23,171,072 bytes
peak RSS, and a 109 ms restart. Baseline/active p99 were 19.006/16.811 ms. Machine-readable evidence
is `benchmark-results/phase-6-maintenance-windows-local.json`.

## Phase boundary

Phase 6 remains single-server storage maintenance. Phase 7 adds the production security,
distribution, observability, and release profile. Custom predicates and clustered partition query
execution remain Phases 8 and 9.
