# Exact string equality generation-cache diagnostic

**Run date:** August 21, 2026  
**Environment:** Windows x64 local diagnostic  
**Dataset:** sealed SCM reference, 100,000 item records, unique indexed `item_code` strings  
**Status:** accepted local optimization evidence; not a Linux or cross-system product claim

## Method

- Exact, case-sensitive UTF-8 equality through the public typed gRPC query API.
- One projected integer primary-key field and one expected row per query.
- Sixteen persistent client channels, one outstanding request per client.
- One-second warmup and three-second measured interval.
- Five independent fresh-server repetitions for each variant. Fresh processes avoid the
  same-process connection-lifecycle step-down observed when the existing harness ran multiple
  repetitions against one server.
- Both variants read the same immutable dictionary, postings, primary, document-table, and record
  files. No ingestion, write, seal, or compaction occurred during measurement.
- Every timed response was decoded and checked; all runs reported zero errors.

## Public-path results

| Variant | Median ops/s | p50 | p95 | p99 | p99.9 | Errors |
|---|---:|---:|---:|---:|---:|---:|
| Re-decode catalog descriptor per request | 27,153 | 466 us | 1,206 us | 2,509 us | 7,379 us | 0 |
| Generation-validated open-store cache | 56,467 | 273 us | 410 us | 494 us | 647 us | 0 |

The cache increased median throughput by 108.0%. Median p50, p95, p99, and p99.9 fell by 41.4%,
66.0%, 80.3%, and 91.2%, respectively.

## Engine-only selectivity results

Five measured repetitions followed a release-build warmup/load for each case.

| Exact-match case | Before ops/s | After ops/s | Change | Before p99 | After p99 | p99 change |
|---|---:|---:|---:|---:|---:|---:|
| One result | 291,130 | 450,364 | +54.7% | 5.403 us | 3.801 us | -29.7% |
| Fifty results across eight sealed generations | 10,511 | 11,127 | +5.9% | 245.887 us | 234.751 us | -4.5% |

The result confirms that collection resolution dominated the unique-match path, while candidate
validation and projection dominate wider matches.

## Resource and follow-up notes

- Persistent and mapped file formats are unchanged; both variants use the identical sealed files.
- Added heap state is one collection name, generation number, and `Arc` per opened collection. It is
  bounded by collection count and never scales with records, terms, or postings.
- This Windows harness did not capture allocator-rate, heap-category, page-fault, or reliable
  process-I/O deltas. Those measurements, plus warm/cold Linux runs and mixed writes/maintenance,
  remain required before publication.
- The existing multi-repetition process lifecycle showed a material throughput step-down after the
  first client generation. That harness/server connection-lifecycle issue should be diagnosed
  separately before using same-process repetitions as an authoritative gate.
