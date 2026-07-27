# Phase 9 clustered partition-query verification

- Date: 2026-07-26
- Branch: `phase/9-clustered-partition-query`
- Scope: partition ownership, discovery, direct routing, gateway query coordination, and bounded
  reduction. Replication, automatic failover, consensus membership, and online rebalancing remain
  explicitly outside this milestone.

## Implemented contract

- `srotara-cluster` defines the validated topology, immutable cluster identity/partition count,
  monotonic epoch, typed `xxh3-64-v1` key hashing, exact primary ownership, authenticated
  distributed cursors, and bounded deterministic reduction.
- `srotara-client` discovers from multiple seeds, rejects foreign or malformed clusters and epoch
  regression, caches immutable snapshots, refreshes with bounded timeouts, and resolves direct
  primary-owner routes without a request-time topology call.
- `TopologyService` exposes complete snapshot and watch APIs. Wrong-owner point requests fail with
  a typed topology-change status plus partition, epoch, and destination metadata.
- Clustered query execution prunes mandatory primary-key equality, otherwise scatters across the
  complete partition set. Each map runs the existing local mmap-native engine. The coordinator
  reduces in `(partition_id, document_id)` order, deduplicates identities, applies the global limit,
  and emits an epoch/cluster-bound continuation cursor.
- Query and correlated-query-batch paths share globally bounded query admission and process-wide
  partition admission. Remote RPC timeouts/retries, connection caching, bounded channels, and gRPC
  flow control prevent unbounded fan-out state.
- Primary/read-your-writes consistency is explicit. Stale availability reads fail because Phase 9
  has no replicas. Complete is the default; partial results require an explicit policy and enumerate
  missing partitions and safe per-partition errors.
- Every locally owned virtual partition opens a separate engine root. Mutable and immutable Storage
  Format V1 files persist the partition ID; opening a file under a different partition directory
  fails closed. The omitted cluster configuration retains the original direct single-server path.
- HTTPS inter-node channels use the node TLS identity and configured CA. Production cluster startup
  rejects plaintext endpoints or a server profile without client-certificate trust.

## Real-process evidence

`crates/srotara-server/tests/clustered_queries.rs` starts actual server binaries:

- Three nodes prove authenticated discovery, smart routing, wrong-owner redirect metadata, routed
  writes, full scatter/gather, deterministic multi-page cursors, primary-key pruning, correlated
  distributed batches, complete-query failure, and explicit partial results after killing an owner.
- Five nodes with ten virtual partitions prove multiple partition engines per node, direct routed
  writes, ten-partition fan-out, complete metadata, and absence of cross-partition identity collapse
  or duplicate rows.

The reducer and client unit suites additionally cover malformed/duplicate ownership, incomplete wire
snapshots, deterministic bounded hashing, arrival-order independence, deduplication, signed cursor
tampering, foreign epochs, and topology regression behavior. Storage tests cover partition header
round trips and wrong-directory rejection.

## Local verification

- `cargo fmt --all -- --check`
- `cargo clippy --workspace --all-targets -- -D warnings`
- `cargo test --workspace`
- `cargo test -p srotara-storage` after correcting the new test's full-file header validation
- `cargo run -p srotara-benchmarks --bin distributed-reduce-load -- --partitions 10
  --rows-per-partition 11 --limit 10 --iterations 10` (debug smoke: 2,692 iterations/s,
  p50 364 us, p99/max 416 us; this is a functional smoke, not release performance evidence)

The workspace suite passed all pre-existing unit and real-server integration groups through the new
Phase 9 groups. Its first complete invocation found only a defect in the newly added storage test
(the test supplied a header slice to a validator that correctly requires the declared full file);
the corrected storage suite and warning-denied workspace Clippy pass cleanly.

## CAP and operational boundary

There is exactly one primary per partition. A missing primary therefore fails a complete query; an
explicit partial query remains available and is visibly incomplete. No replica is consulted and no
ownership failover is claimed. Static topology snapshots are supervisor/configuration supplied;
epoch mismatches fail closed and clients refresh from seeds. A future consensus control plane may
publish new snapshots, but cannot weaken the cursor, ownership, completeness, or storage-identity
contracts established here.
