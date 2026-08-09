# ADR 0003: Phase 2 record, primary-index, and recovery architecture

- Status: Accepted
- Date: 2026-07-25
- Decision owners: Quill IT
- Scope: Canonical records, primary-key lookup, mutable deltas, cache-async commits,
  sealing, and restart recovery

## Context and workload

Phase 2 must ingest at least one million flat typed documents, retain scalar and
one-dimensional array values, and provide low-tail-latency primary-key CRUD. The
canonical data set and indexes may be larger than heap. Startup must map immutable
files and replay only a bounded mutable suffix. Srotara is a cache rather than the
source of truth, so `CACHE_ASYNC` may lose a recent acknowledged suffix after a
machine failure, but it must never expose a partial mutation or return a record for
the wrong key.

The expected mixed workload is 90% reads, 5% puts, and 5% deletes with both uniform
and hot-key distributions. The single-server path must remain direct. Future
partition routing and replication must be able to order mutations by
`(collection_id, partition_id, commit_sequence)` without treating a physical mmap
offset as a distributed identity.

## Prior art reviewed

### RocksDB

RocksDB writes mutations to a sequential WAL, applies them to a bounded memtable,
turns a full memtable immutable, and flushes it to an immutable sorted file. Its WAL
uses checksummed, length-delimited records in fixed-size blocks so recovery can
identify complete records and reject or skip damaged tails. Non-sync writes return
after data reaches process/operating-system buffering and explicitly accept recent
loss after a machine failure. RocksDB also stalls writes when bounded mutable or
level-zero limits are exceeded.

Primary sources:

- [RocksDB WAL file format](https://github.com/facebook/rocksdb/wiki/Write-Ahead-Log-File-Format)
- [RocksDB memtable and flush model](https://github.com/facebook/rocksdb/wiki/MemTable)
- [RocksDB non-sync write contract](https://github.com/facebook/rocksdb/wiki/Basic-Operations)
- [RocksDB write stalls](https://github.com/facebook/rocksdb/wiki/Write-Stalls)

Advantages relevant to Srotara are sequential mutation capture, bounded mutable
state, explicit asynchronous durability, and deterministic replay. A heap-native
skip list is rejected because Srotara's canonical mutable structures must also be
mmap-native.

### SQLite WAL

SQLite WAL commits by appending a commit marker rather than overwriting the main
database. Readers remember a valid commit boundary while checkpoints move committed
pages into the main file. The WAL is a persistent part of database state, and the
WAL-index is memory mapped for fast frame lookup. Normal synchronous mode can omit
the per-transaction sync when the application accepts power-loss durability risk.

Primary sources:

- [SQLite write-ahead logging](https://www.sqlite.org/wal.html)
- [SQLite WAL-mode file format and mmap WAL-index](https://www.sqlite.org/walformat.html)
- [SQLite database/WAL file format](https://www.sqlite.org/fileformat.html)
- [SQLite atomic-commit failure analysis](https://www.sqlite.org/atomiccommit.html)

The useful pattern is a distinct append boundary followed by logical visibility and
later checkpoint/seal work. SQLite's multi-process shared-memory locking is rejected:
Srotara already owns its data directory exclusively and needs a simpler
single-process fast path.

### LMDB

LMDB operates directly on a memory-mapped B+tree, uses copy-on-write pages, and
allows readers to retain stable views while one serialized writer publishes a new
root. It demonstrates that persistent lookup structures can be the mapped
representation rather than a heap copy.

Primary source:

- [MDB: A Memory-Mapped Database and Backend for OpenLDAP](https://www.openldap.org/pub/hyc/mdb-paper.pdf)

LMDB's full transactional B+tree and historical reader model are rejected for V1:
Srotara requires exact-key hash lookup, accepts `READ_COMMITTED_CACHE`, and does not
promise database snapshot isolation.

### Aerospike

Aerospike's primary index stores compact metadata including generation, expiration,
and exact record location. It partitions index ownership and breaks large index
trees into independently synchronized units to reduce traversal depth and lock
contention. Its storage engine uses large sequential blocks and separates record
identity from physical location.

Primary sources:

- [Aerospike primary index architecture](https://aerospike.com/docs/database/learn/architecture/data-storage/primary-index)
- [Aerospike architecture overview](https://aerospike.com/docs/database/learn/architecture/)

The compact authoritative metadata and stable identity lessons are selected.
Aerospike's DRAM-default red-black-tree implementation is rejected because it would
violate Srotara's mmap-native and bounded-heap requirements.

## Decision

### Canonical record

Use Canonical Record Encoding V1 exactly as specified in
`docs/storage-format-v1.md`:

- pointer-free little-endian headers and directories;
- stable field IDs;
- fixed-width scalar/array areas and bounded variable-width areas;
- absolute stored expiration, document version, and commit sequence;
- CRC32C validation before a typed view is returned.

JSON is an ingestion representation, not storage. It is schema-decoded into
canonical values before entering the commit sequencer.

### Mutable write path

Each collection owns a short commit sequencer and a bounded mapped generation:

1. Validate and canonical-encode outside the sequencer.
2. Resolve or allocate the stable document ID.
3. Allocate document version and collection-local commit sequence.
4. Append one complete checksummed frame to the preallocated mapped recovery log.
5. Apply the current record reference to the mapped primary delta.
6. Publish the visible sequence with release ordering.
7. Return `CACHE_ASYNC`.
8. Flush in a bounded background task and advance the durable sequence.

Record append, primary update, and visibility publication remain inside the short
sequenced section. Encoding, gRPC parsing, and response serialization remain
outside it. Different-key requests can therefore prepare concurrently without a
collection-wide lock around CPU-heavy work.

The frame carries the canonical key and complete canonical record (or tombstone),
so the mutable primary delta is derived state. Recovery scans to the last complete
frame, rejects interior corruption, ignores a torn final frame, and rebuilds the
mapped primary delta idempotently.

### Primary lookup

Use the V1 seeded XXH3-64 open-addressed format frozen by ADR 0002:

- at most 70% published load;
- linear probing with a 64-probe construction and lookup bound;
- full canonical key-byte verification after every fingerprint match;
- no heap hash map containing all keys.

The current mapped delta is checked first, followed by immutable generations from
newest to oldest. A tombstone terminates lookup. Document IDs never change for a
key and are never reused.

### Allocation-free point-read key view

The public boundary retains typed `STRING`, `INT64`, and `BYTES` primary keys. A
single-key read passes a non-owning canonical byte view into the primary index:

- `STRING` and `BYTES` borrow the request-owned contiguous bytes;
- `INT64` uses its deterministic eight-byte little-endian encoding in a stack value;
- mutation and batch paths may continue to own canonical bytes where their lifetime
  crosses an immediate lookup.

This follows RocksDB's use of a non-owning `Slice` for caller-owned key bytes and
Abseil's heterogeneous lookup pattern, both of which avoid constructing a temporary
owning key solely to perform a read. Aerospike likewise accepts typed string, integer,
or blob user keys and derives a fixed digest for constant-time primary access.

Primary sources:

- [RocksDB basic operations and `Slice`](https://github.com/facebook/rocksdb/wiki/Basic-Operations)
- [Abseil containers and heterogeneous lookup](https://abseil.io/docs/cpp/guides/container)
- [Aerospike key design](https://aerospike.com/docs/develop/data-modeling/key-design)

The selected change removes one temporary allocation from an ordinary point read
without changing hashing, the per-collection seed, exact-key collision verification,
the persisted V1 format, or partition routing. A direct-address integer format was
not selected for this step because it would require a new density contract and file
format, would amplify sparse key spaces, and cannot replace the required generic
`STRING`/`BYTES` path. A B+tree remains rejected for exact-key V1 reads because it
adds ordered traversal without serving a required range operation.

### Sealing and backpressure

Seal before any mapped log/table capacity, 70% load, or 64-probe bound is exceeded.
Sealing writes and validates immutable record, primary-hash, and dense
document-ID files, then publishes a new mapping-safe read view. At most eight
uncompacted sealed delta generations are admitted in Phase 2. If sealing cannot
reserve disk/mapping capacity, the collection rejects writes with stable
backpressure while existing safe reads continue.

Full multi-generation compaction remains Phase 6. Phase 2 sealing does not rewrite
older immutable generations.

## Failure behavior

- A validation, capacity, append, or delta failure before visible-sequence
  publication returns an error and leaves the prior visible state authoritative.
- A process crash can recover any complete persisted suffix, including a mutation
  whose response was lost.
- A torn final frame is ignored. Checksum or structural corruption before the tail
  fails the collection closed.
- Background flush failure marks the collection degraded and backpressures writes.
- Published immutable files are never modified or truncated.
- Readers own `Arc`-pinned mapping views, so publication and later reclamation
  cannot unmap bytes in use.

## Memory and amplification

- Heap: bounded collection handles, request buffers, and mapping metadata; no
  per-key canonical heap map.
- Mapped mutable bytes: one configured recovery generation plus one configured
  primary delta per active written collection.
- Write amplification before sealing: one recovery-frame write and one mapped
  primary-slot update. Sealing adds immutable record/index output.
- Read amplification: current delta plus at most eight sealed delta generations
  before Phase 6 compaction.

## Single-server and cluster/CAP impact

Single-server requests call the local collection store directly beneath the gRPC
adapter. No coordinator, consensus operation, or network hop is introduced.

Stable collection ID, partition ID `0`, document ID, document version, commit
sequence, and logical file UUID are persisted. A future cluster may assign
partition ownership and replicate mutation frames without changing canonical
records or primary-index semantics. Physical record offsets remain node-local.

Phase 2 is single-primary and linearizable within one process. It does not permit
split-brain writes or stale-replica reads. During a future partition, a strong write
must reach the fenced current primary or fail; availability-oriented replica reads
must be a later explicit consistency mode with freshness metadata.

## Verification

- Golden and malformed canonical-record, recovery-log, primary-index, and
  document-table fixtures on Windows x64 and Linux x64.
- Fuzz targets for record and primary-index readers.
- Real-server gRPC CRUD, bulk streaming, restart, lost-response retry, corruption,
  cancellation, parallel isolation, and crash-boundary tests.
- Collision/full-key verification and table load/probe-bound tests.
- One-million-document public streaming load, warm/cold primary reads, and
  read/write/delete mixes with p50/p95/p99/p99.9, mapped bytes, RSS, and heap
  evidence.

## Consequences

The selected design is more complex than a heap hash map plus JSON files, but it
preserves the application's defining mmap-native property and bounds startup heap.
`CACHE_ASYNC` deliberately does not provide database durability. Clients that need
a source of truth must retain one outside Srotara and be prepared to refill a
recent lost suffix.
