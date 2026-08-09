# ADR 0014: Point-read structural optimization gates

Status: accepted; lock-free publication and primary-slot V2 deferred

## Problem and measured workload

After adding the integer one-field wire path, determine whether to (1) replace the collection-state
read lock with atomic snapshot publication and (2) enlarge immutable primary slots so they contain
the complete record reference. The measured workloads contain 100k and 1M integer keys, one, 16,
and 32 readers, active cache-async mappings, five repetitions, and no concurrent writes during the
read window.

Sampled active-key results were approximately 1.27–1.29 microseconds for primary resolution and
0.09–0.16 microseconds waiting for the collection-state read lock. End-to-end one-reader p50 was
166–168 microseconds. The active `MutablePrimaryDelta` entry already contains its complete
`PrimaryRecordRef`; no document-ID table hop occurs on that path.

## Prior art

- [RocksDB SuperVersion](https://github.com/facebook/rocksdb/wiki/Terminology) publishes a coherent
  set of live memtables and files and retains old versions for existing readers.
- [ArcSwap performance guidance](https://docs.rs/arc-swap/latest/src/arc_swap/docs/performance.rs.html)
  provides mostly wait-free reads but explicitly requires workload-specific measurement; stores are
  more expensive and guards must not cross async yield points.
- [Aerospike primary index](https://aerospike.com/docs/database/learn/architecture/data-storage/primary-index)
  stores the exact record location in each primary entry, accepting a documented 64-byte entry and
  using many independently locked sprigs at very high scale.
- [RocksDB SST lookup](https://github.com/facebook/rocksdb/wiki/Indexing-SST-Files-for-Better-Lookup-Performance)
  searches mutable state before immutable files and uses file/index organization appropriate to
  ordered SST data rather than forcing one structure on every level.

## Decision

Do not add `ArcSwap` or a copied read-state graph now. Srotara's active primary, recovery log,
document table, and secondary deltas are mmap-backed mutable structures updated together. An atomic
outer pointer alone would not make those inner mutations immutable; making a new full snapshot per
write would violate bounded-work and mmap-native requirements. A safe RocksDB-style publication
model first requires an independently synchronized active delta plus immutable generation view.
The maximum observed lock-wait saving is below one tenth of one percent of end-to-end p50.

Do not change the immutable on-disk primary slot yet. Active cache hits—the workload under test—
already return a direct record reference. Immutable lookup performs a second bounded mapped lookup
through `DocumentTable`, preserving independent document-ID query resolution and the V1 format.
Changing that foundational slot requires V1/V2 readers, golden files, corrupt-input coverage,
restart/upgrade tests, mapped-memory accounting, and warm/cold sealed-generation evidence. None of
the active-path measurements can demonstrate a benefit for it.

## Reconsideration gates

Prototype snapshot publication only when concurrent write/seal/compaction profiling attributes at
least 5% of p99 or 10% of engine time to state-lock waiting. Prototype an immutable direct-reference
slot only after a forced-seal/restart profile attributes at least 10% of key-read engine time to the
document-table hop. Both prototypes must retain old mappings until readers release them and must
pass crash, corruption, restart, and heap/mapped-byte tests before format acceptance.

## Single-server and cluster impact

The current direct local path and V1 identities remain unchanged. No physical offset becomes a
wire or distributed identity. A future published view would be collection/partition-local and
would not alter routing, retry idempotence, replica freshness, or the current-primary consistency
contract. Deferral therefore introduces no CAP change.
