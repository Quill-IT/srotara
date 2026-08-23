# ADR 0016: Generation-validated open-collection cache

- Status: accepted for measured implementation
- Date: 2026-08-21

## Problem and workload

Exact string equality over the 100,000-item SCM collection spent more time resolving and decoding
the collection descriptor than probing the secondary dictionary, validating the one candidate,
and projecting its integer key. The affected workload is a warm, read-only, exact and
case-sensitive match on one unique indexed string, one returned field, sixteen persistent gRPC
clients, one outstanding request per client, and a sealed mmap-native dictionary/posting
generation. Collection creation, update, deletion, and recreation remain concurrent catalog
operations that must invalidate stale runtime handles.

The catalog snapshot remains the canonical mmap-native source of truth. The optimization may cache
only bounded runtime metadata proportional to the number of opened collections; it must not copy
document keys, string terms, postings, or complete catalog files into heap-native structures.

## Prior art

- [RocksDB SuperVersion](https://github.com/facebook/rocksdb/wiki/Terminology) binds readers to a
  coherent version of live memtables and immutable files. A flush or compaction publishes a new
  version while in-flight readers may finish on the old one.
- [SQLite `schema_version`](https://www.sqlite.org/pragma.html#pragma_schema_version) is checked as
  statements run so cached compiled state is reused while the schema generation is unchanged and
  invalidated after a schema change.
- [RocksDB live SST tracking](https://github.com/facebook/rocksdb/wiki/How-we-keep-track-of-live-SST-files)
  retains referenced old versions until readers release them rather than invalidating an active
  read in place.

These patterns were designed for read-mostly metadata with infrequent publication. They trade a
small bounded runtime cache and generation check for avoiding repeated parsing or reconstruction.
Failure behavior is fail-closed on version mismatch; old pinned state remains valid only for work
that began before publication.

## Decision

Maintain a process-local name-to-open-store cache alongside the existing collection-ID map. Each
entry contains only the public collection name, the catalog generation from which it was resolved,
and an `Arc` to the already-open `CollectionStore`.

On the hot path:

1. Read the cached entry by exact collection name.
2. Compare its generation with the current mmap catalog generation while holding the catalog read
   view.
3. Reuse the store only when the generations match.
4. On a mismatch or miss, resolve the descriptor and generation from one pinned catalog view,
   open or reuse the collection by stable collection ID, and replace the cache entry.

Catalog publication still acquires the write side of the same read-view lock. Therefore a cache
hit linearizes before a concurrent catalog publication, and an operation already in flight may
finish against its pinned store. A later operation observes the new generation and revalidates.
Deletion and same-name recreation cannot reuse the stale collection ID.

The additional heap is one bounded runtime entry per opened collection. Persistent catalog,
record, primary, dictionary, posting, range, and mutable-delta formats are unchanged. Mapped bytes,
write amplification, recovery behavior, and storage I/O are unchanged. Catalog mutations perform
one later cache refresh per accessed name; no invalidation scan or broadcast is required.

## Rejected alternatives

- Caching descriptors without a generation check can serve a deleted or recreated collection and
  is incorrect.
- Copying the complete catalog into a heap hash map duplicates canonical mmap metadata and is not
  required for this hot path.
- Replacing the catalog read view with a new lock-free publication mechanism expands the change to
  all catalog lifetimes without evidence that the short generation check is a bottleneck.
- Adding a string-specific wire protocol before removing collection-resolution overhead would
  optimize around a shared engine cost and duplicate query semantics prematurely.

## Verification

- Catalog and engine unit suites pass.
- A real-server integration test warms the open collection through `GetDocument`, deletes the
  collection through the public administration API, and verifies the next public document read
  returns typed `COLLECTION_NOT_FOUND` rather than using the cached store.
- The engine-only five-run median for one exact result increased from 291,130 to 450,364 queries/s;
  p99 fell from 5.403 to 3.801 microseconds.
- The engine-only five-run median for fifty results increased from 10,511 to 11,127 queries/s; p99
  fell from 245.887 to 234.751 microseconds.
- Against the same sealed 100,000-term files, five independent fresh-server public gRPC runs
  increased median throughput from 27,153 to 56,467 queries/s. Median p50/p95/p99/p99.9 changed
  from 466/1,206/2,509/7,379 microseconds to 273/410/494/647 microseconds, with zero errors.

The Windows run is a controlled local diagnostic. Linux warm/cold mappings, allocation-rate and
resident-memory sampling, mixed writes, and maintenance interference remain required before a
cross-system or production performance claim.

## Single-server and cluster impact

Single-server requests still make one direct local engine call below the transport. The cache key
is the logical collection name and the validated store retains stable collection/partition/schema
identities; no mmap offset or node-local path becomes public.

Cluster routing remains above local storage. Each partition-local engine validates its own catalog
generation before reusing a store. A generation mismatch causes local re-resolution, not a stale
replica read or consistency downgrade. Retry, failover, topology epochs, and CAP behavior are
unchanged.
