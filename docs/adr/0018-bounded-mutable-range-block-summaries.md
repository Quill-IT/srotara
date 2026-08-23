# ADR 0018: Bounded mutable range block summaries

- Status: Accepted
- Date: 2026-08-23

## Problem and workload

The V1 mutable range delta is a bounded mmap-backed append log. Its lookup path nevertheless read
and checksum-validated every pending entry, copied every key into an owned `Vec`, and maintained a
`BTreeMap` node for each matching document. A selective query therefore performed work
proportional to the complete active generation instead of the candidate set.

On a 50,000-record active generation with no sealed files, a one-value integer range achieved a
five-process median of 388 queries/s with 3.353 ms p99. A 10,000-value range achieved 311 queries/s
with 4.035 ms p99. The target workload is a latency-sensitive single-server ingest generation with
range values that usually have physical locality, while preserving updates, removals, arrays,
restart recovery, bounded memory, and the existing Storage Format V1.

## Prior art

### PostgreSQL BRIN

PostgreSQL BRIN stores summaries for consecutive physical block ranges. Its min/max operator
classes use the smallest and largest value in each range to reject ranges that cannot match, then
recheck entries in selected ranges. Smaller block ranges use more metadata but prune more
precisely.

- [PostgreSQL BRIN indexes](https://www.postgresql.org/docs/current/brin.html)

This is a close fit for Srotara's append-only mutable mapping. Srotara adopts lossy per-block
min/max pruning and exact rechecks, with a fixed entry count chosen from measured metadata and scan
costs. It does not adopt PostgreSQL's heap tuple/page machinery.

### Apache Parquet

Parquet's page index stores per-page minimum and maximum values separately from column data so a
reader can skip pages without reading or deserializing their contents. Ordered columns can use
binary search; unordered columns still benefit from testing compact page summaries first.

- [Parquet page index](https://parquet.apache.org/docs/file-format/pageindex/)

Srotara follows the separation between compact derived summaries and canonical mapped data. Exact
entry validation remains in the selected blocks, so summaries are never trusted as authoritative.

### RocksDB

RocksDB partitions large index/filter structures and keeps a small top-level index that directs a
lookup to relevant lower-level blocks. This reduces cache pollution and the amount of data touched
by selective reads, at the cost of another metadata lookup.

- [RocksDB partitioned index/filters](https://github.com/facebook/rocksdb/wiki/Partitioned-Index-Filters)
- [RocksDB index block format](https://github.com/facebook/rocksdb/wiki/Index-Block-Format)

Srotara adopts the small top-level-metadata principle. It does not add another persistent mapped
file or cache hierarchy because the existing mutable range file is bounded and reconstructed from
the recovery log.

## Decision

Keep the V1 mutable range file and its append semantics unchanged, and add a bounded runtime block
index:

1. Divide appended entries into blocks of 512 physical entries.
2. Maintain sorted field summaries per block. Each `(field ID, value type)` summary stores inline
   minimum and maximum keys; keys remain bounded at 16 bytes and require no per-key heap allocation.
3. Reject blocks whose field is absent or whose min/max interval cannot overlap the query. Treat
   selected summaries as lossy and checksum-validate and compare every selected mapped entry.
4. Borrow entry keys directly from the mapping instead of reconstructing owned `RangeEntry`
   objects on the query path.
5. Record matching `(document ID, append ordinal, operation)` values in one contiguous vector,
   sort by document ID and newest ordinal, and retain the latest matching add/remove operation.
   This preserves replacement, delete, and array semantics while avoiding per-document tree nodes.

The summaries are derived, non-canonical runtime metadata. WAL replay invokes the normal append
path and reconstructs them after restart. They scale with active blocks and range-indexed fields,
remain bounded by the configured delta capacity, and do not change mapped bytes, file identities,
checksums, headers, manifests, or compaction input.

## Rejected alternatives

- **Continue the full mapped-log scan:** simple, but measured selective-query latency grows linearly
  with all pending range entries.
- **Rebuild a heap tree containing every mutable posting:** provides ordered lookup but conflicts
  with the mmap-native model and adds pointer, allocator, and startup amplification.
- **Add a persistent sorted sidecar or mapped B+tree now:** can make randomly ordered active data
  more predictable, but changes a foundational mutable format and recovery/space accounting. It
  requires a separate format decision and mixed-write benchmark.
- **Trust summaries without exact rechecks:** min/max summaries are lossy and cannot establish
  record visibility, latest operation, or exact predicate truth.
- **Make blocks much smaller:** improves selective pruning but increases summary memory,
  allocation frequency, and write-path metadata work. The selected 512-entry block is 20 KiB of
  canonical range entries and bounded the measured narrow scan to 512 entries.

## Verification

- A focused index test creates three complete blocks, proves an exact query scans only one block,
  proves a disjoint query scans zero entries, and verifies remove/add visibility across blocks.
- Existing index tests cover inclusive/exclusive bounds and array-style duplicate document IDs.
- Engine tests cover replacement, deletion, capacity sealing, immutable publication, and restart.
- The real-server range integration test covers numeric, float, decimal, date, timestamp, arrays,
  residual predicates, pagination, cursor integrity, TTL, deletion, shutdown, and recovery.
- The concurrent public query-batch suite passes with bounded admission and cancellation behavior.
- Five fresh-process measurements over 50,000 active records improved one-value throughput from
  388 to 52,280 queries/s (+13,376%); median p99 fell from 3.353 ms to 26 microseconds (-99.2%).
- The 10,000-value workload improved from 311 to 2,134 queries/s (+586.3%); median p99 fell from
  4.035 ms to 0.649 ms (-83.9%). Engine-reported mapped bytes were unchanged at 570,425,344 and
  sampled median peak working set changed by less than 0.1%.

These Windows results are local warm-mapping diagnostics, not release claims. Randomized insertion,
cold mappings, allocator rate, page faults, I/O, and mixed foreground writes/maintenance remain
required on the Linux performance runner. In particular, min/max pruning is strongest when values
have physical locality; a future mapped sorted sidecar may be warranted if randomized active
generations miss the target.

## Single-server and cluster impact

The single-server fast path remains one local collection-state read and checked mmap access. There
is no coordinator, network hop, global lock, or persistent-format migration. Query working memory
is contiguous and proportional to entries in overlapping blocks rather than all active entries
when summaries prune successfully.

Collection, partition, document, generation, schema, commit, and append ordering identities are
unchanged. Each cluster partition independently performs the same local block pruning before the
existing scatter/gather reducer. Retries replay the same idempotent document mutation semantics;
replica freshness, failover, partial-result behavior, and CAP contracts are unchanged.
