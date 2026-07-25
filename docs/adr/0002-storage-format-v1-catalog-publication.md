# ADR 0002: Storage Format V1 and catalog publication

- Status: Accepted
- Date: 2026-07-25
- Phase: 1

## Problem and workload

Srotara needs a portable mmap-native catalog and per-collection manifest before document or index
files can be published. Startup must validate up to 10,000 collection descriptors without
reconstructing future records or indexes on the heap. Collection administration is a low-rate
control-plane workload, while later key and query operations remain latency-sensitive data-plane
work. The cache may lose a recent data suffix under `CACHE_ASYNC`, but it must never expose a half
collection, wrong schema, unchecked offset, or mixed file generation.

## Prior art

Three primary-source designs informed the decision:

1. [RocksDB Overview](https://github.com/facebook/rocksdb/wiki/RocksDB-Overview) records database
   state changes in a MANIFEST and uses it to make file additions and deletions persistent.
   [Track WAL in MANIFEST](https://github.com/facebook/rocksdb/wiki/Track-WAL-in-MANIFEST) further
   shows why the authoritative manifest must identify and verify live recovery files instead of
   trusting directory enumeration alone.
2. [SQLite Atomic Commit](https://www.sqlite.org/atomiccommit.html) documents complete-file and
   journal flush boundaries, pessimistic short-write assumptions, atomic visibility points, and
   fault testing around every commit step.
3. [LMDB's public API](https://github.com/LMDB/lmdb/blob/mdb.master/libraries/liblmdb/lmdb.h)
   documents a memory-mapped database with read transactions whose data remains valid for the
   transaction lifetime and a single-writer model for publication.

The primary hash selection also follows the official
[XXH3 stability contract](https://xxhash.com/doc/v0.8.2/group___x_x_h3__family.html): XXH3 has a
portable formulation, stable output from xxHash 0.8, 64-bit and seeded variants, and identical
results across supported platforms.

## Decision

- Every V1 file begins with the same pointer-free 64-byte little-endian header and uses relative
  64-bit offsets.
- Bounded blocks use CRC32C. Authoritative manifests carry SHA-256 digests for referenced complete
  files.
- Published files are immutable and mapped read-only. The storage crate owns the file handle for
  the entire mapping lifetime and is the only unsafe mapping boundary.
- Catalog and manifest generations are complete new files. Publication writes a restrictive
  same-directory temporary file, completes the write, flushes it, renames it to a never-reused
  generation name, then flushes the directory where supported.
- The catalog is authoritative for collection visibility and active manifest generation. A
  manifest created before catalog publication is an ignored orphan; a catalog generation is not
  accepted unless its referenced manifest digest validates.
- Catalog readers operate on the mapped directory and decode only requested descriptor records.
  Mutations materialize descriptors only while constructing a replacement generation.
- YAML reconciliation validates the complete set first and publishes all non-conflicting changes
  in one catalog generation.
- Primary index V1 freezes seeded XXH3-64, little-endian per-collection seed derivation, linear
  open addressing, 32-byte slots, 70% maximum load, a 64-probe construction bound, 64 KiB checksum
  blocks, and 8-byte alignment. If a build exceeds the probe bound it grows and rebuilds rather
  than publishing an incomplete table.

## Rejected alternatives

- A heap `HashMap` reconstructed at startup violates mmap-native scaling and creates heap use
  proportional to all collection or key metadata.
- In-place catalog mutation risks readers observing partially written descriptors and complicates
  Windows mapped-file lifetime behavior.
- A single mutable `CURRENT` file would add an overwrite/torn-write boundary. V1 instead discovers
  generation filenames and validates the highest published catalog.
- FNV-1a was portable but materially slower in the Phase 1 hash benchmark. Rust's
  `DefaultHasher` is not a persisted-format contract and was also slower.
- A 90% open-addressing load target produced materially worse average and maximum probe lengths.

## Verification

- Component tests cover canonical schema encoding, defaults, invalid keys/indexes/decimal
  definitions, headers, checked ranges, CRCs, immutable overwrite refusal, mapped lifetimes, and
  catalog restart.
- Real-server gRPC tests cover YAML equivalence, CRUD administration, pagination, optimistic
  expiration versions, parallel mutations, restart, corruption, missing manifests, and process
  aborts immediately before and after manifest/catalog flush and rename boundaries.
- Golden fixtures cover every V1 file kind on native Windows x64 and Linux x64 CI.
- Release benchmarks record the 1,000,000-key hash/probe comparison and the 10,000-collection
  create/list/get/restart workload.

## Single-server, cluster, and CAP impact

The single-server path maps local files directly and requires no coordinator or network hop.
Collection IDs, schema versions, manifest generations, partition ID zero, and deterministic
fingerprints are stable inputs to a future CP metadata plane. Phase 1 is control-plane metadata:
schema and collection changes favor consistency and fail closed. No data-plane availability or
replication claim is introduced.
