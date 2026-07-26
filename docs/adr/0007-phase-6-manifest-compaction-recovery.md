# ADR 0007: Phase 6 Manifest Compaction and Recovery

- Status: accepted for Phase 6
- Date: 2026-07-25

## Context

Append-only recovery, primary, equality, and range generations make foreground writes cheap, but
overwrites, deletes, expired records, stale postings, and old manifests otherwise grow without
bound. Maintenance must preserve mmap-native reads, keep authoritative corruption fail-closed,
isolate rebuildable secondary corruption, and remain recoverable at every publication boundary.

## Prior art

- RocksDB separates immutable runs from background compaction, uses configurable triggers and
  bounded background concurrency, and publishes replacement sorted runs before obsolete inputs are
  removed.
- LMDB does not reclaim pages that may still be visible to a pinned reader transaction.
- Tantivy/Lucene use immutable segments plus a small published metadata file, merge segments in the
  background, and garbage-collect files not referenced by the active metadata.

Primary references:

- <https://github.com/facebook/rocksdb/wiki/Compaction>
- <https://github.com/facebook/rocksdb/wiki/Leveled-Compaction>
- <https://www.lmdb.tech/doc/group__readers.html>
- <https://docs.rs/tantivy/latest/tantivy/directory/index.html>
- <https://lucene.apache.org/core/9_8_0/core/org/apache/lucene/index/TieredMergePolicy.html>

## Decision

V1 uses one configurable immutable tier. Reaching the generation trigger, or an administrative
request, rewrites all current live records into one replacement generation. The rewrite validates
the latest primary version for every document ID and omits tombstones, expired versions, stale
record versions, stale equality/null postings, and stale range entries.

Each collection has a checksummed mmap-native storage manifest. It identifies the active recovery
generation and every sealed generation, including SHA-256 digests for the authoritative
record/primary/document bundle and the rebuildable dictionary/posting/range bundle. Publication is:

1. write every replacement file to a unique temporary path;
2. flush, checksum, rename, and validate each immutable mapping;
3. create the next recovery and mutable-delta mappings;
4. publish and validate the next storage manifest;
5. swap the in-process generation view;
6. release old mappings and attempt physical deletion.

Crashes before manifest publication retain the previous view. Crashes after publication select the
new view and discover unreferenced output as reclaimable orphan files. Failed deletion does not
disable writes; it increments pending reclamation and is retried by background maintenance and on
restart.

Compaction is globally admitted. A collection mutation gate pauses writes while a stable generation
is rewritten, but the long rewrite holds only a shared state view, so point and secondary readers
continue using pinned mappings. The final manifest/view swap waits for those readers before old
mappings are released. Configuration bounds input bytes and secondary-builder heap, optionally
throttles approximate sequential I/O, yields CPU after a document interval, and preserves minimum
free space plus an emergency reserve.

Authoritative record, primary, document-table, recovery, catalog, and manifest corruption fails
closed. Dictionary, posting, or range corruption quarantines secondary queries while primary-key
reads remain available. Rebuild maintenance derives all secondary structures from authoritative
current records and clears quarantine only after the new manifest is published.

## Consequences

- Generation, recovery-log, tombstone, stale-posting, mutable-delta, and manifest growth is bounded
  by sealing plus full-tier compaction.
- Mapped immutable data may exceed the configured compaction heap because records remain mapped;
  only bounded index-build state is admitted to heap.
- Foreground reads continue during the rewrite; writes wait behind collection maintenance.
- A single V1 tier favors simple recovery and low read amplification. Additional leveled/tiered
  selection policies may be added without changing the manifest publication contract.
- Recovery metrics and operation status expose quarantine, disk pressure, bytes reclaimed,
  generations, and pending reclamation without exposing internal paths or document values.

