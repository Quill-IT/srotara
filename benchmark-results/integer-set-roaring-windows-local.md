# Integer-set HashSet versus Roaring evaluation

**Run date:** August 8, 2026  
**Status:** Complete focused benchmark and adaptive query-candidate implementation; checksums matched

## Question and existing design

Primary-key retrieval does not use a heap `HashMap` containing every document key. It uses the
bounded mmap-native seeded XXH3-64 open-addressed primary index specified by ADR 0003. The engine's
heap `HashMap` contains bounded open collection handles, not document records.

Roaring cannot replace the primary index because a bitmap represents integer membership and set
algebra, not `canonical key -> document metadata/record reference`. Srotara already uses an
adaptive Roaring-style mmap posting representation for equality indexes with at least 4,096
document IDs, alongside inline, delta-varint, and dense bitmap alternatives.

Before this change, Boolean query execution decoded posting IDs into `BTreeSet<u64>` request state.
The implementation now retains that tree for fewer than 4,096 candidates, promotes larger sets to
`RoaringTreemap`, uses bitmap union/intersection/difference, and demotes small intersection results.
This is bounded transient request state; canonical indexes remain in the validated mmap format.

## Method

- Windows 11 Home 10.0.26200
- 13th Gen Intel Core i5-13400F, 16 logical processors, 32 GiB physical memory
- Rust 1.88.0, release profile
- Rust `HashSet<u64>` versus `roaring::RoaringTreemap` 0.11.2
- One million unique IDs per set
- One million deterministic membership probes per representation, 50% hits and 50% misses
- Fifty intersection-cardinality operations against another one-million-ID set with 50% overlap
- Dense sequential IDs and sparse IDs with stride 1,024
- Five consecutive repetitions; tables report the median of each metric

The membership loop records each operation in an HDR histogram. Values at or below the platform
timer resolution should not be interpreted as literal nanosecond execution times; throughput is
the more reliable comparison at that scale.

## Results

### Construction and membership

| Distribution | Representation | Build values/s | Membership ops/s | p50 | p95 | p99 | p99.9 |
|---|---|---:|---:|---:|---:|---:|---:|
| Dense sequential | HashSet | 45,501,081 | 9,628,865 | 100 ns | 200 ns | 300 ns | 500 ns |
| Dense sequential | Roaring | 129,905,559 | 15,838,046 | <= timer resolution | 100 ns | 100 ns | 100 ns |
| Sparse, stride 1,024 | HashSet | 49,530,451 | 9,576,691 | 100 ns | 200 ns | 300 ns | 500 ns |
| Sparse, stride 1,024 | Roaring | 31,195,408 | 6,318,457 | 100 ns | 200 ns | 200 ns | 500 ns |

For dense IDs, Roaring built 2.85 times faster and membership throughput was 1.64 times higher. For
the sparse distribution, Roaring built at 0.63 times HashSet throughput and membership ran at 0.66
times HashSet throughput.

### Intersection cardinality

| Distribution | Representation | Intersections/s | p50 | p95 | p99 | p99.9 |
|---|---|---:|---:|---:|---:|---:|
| Dense sequential | HashSet | 29 | 31.23 ms | 49.02 ms | 52.69 ms | 52.69 ms |
| Dense sequential | Roaring | 180,701 | 5.30 us | 5.40 us | 10.30 us | 10.30 us |
| Sparse, stride 1,024 | HashSet | 31 | 30.23 ms | 39.22 ms | 49.94 ms | 49.94 ms |
| Sparse, stride 1,024 | Roaring | 2,252 | 436.48 us | 512.77 us | 609.79 us | 609.79 us |

Roaring intersection-cardinality throughput was approximately 6,155 times higher for the dense
distribution and 72.7 times higher for the sparse distribution. Both representations returned the
same cardinality checksum in every run.

### Size evidence

| Distribution | HashSet capacity | HashSet u64 slot payload lower bound | Roaring serialized bytes |
|---|---:|---:|---:|
| Dense sequential | 1,835,008 buckets | 14,680,064 bytes | 131,220 bytes |
| Sparse, stride 1,024 | 1,835,008 buckets | 14,680,064 bytes | 2,125,020 bytes |

The HashSet lower bound counts only eight payload bytes per reserved bucket; its actual heap use is
higher because it also needs control/hash-table metadata. Serialized Roaring size is exact, but it
is not a measurement of the crate's transient heap representation. The production Srotara index
uses its own validated mmap file format rather than retaining this crate's heap structure.

## Existing hot-path before/after

The engine hot-path benchmark used 50,000 records, eight sealed generations, and 100,000 operations
per workload. These are single before/after diagnostic runs, not the five-repetition focused-set
medians above.

| Workload | Metric | Before | Adaptive candidates | Change |
|---|---|---:|---:|---:|
| Sealed primary-key hit | Throughput | 372,771 ops/s | 384,692 ops/s | +3.2% |
| Sealed primary-key hit | p50 / p95 / p99 / p99.9 | 2.60 / 2.80 / 4.30 / 11.30 us | 2.50 / 2.60 / 4.20 / 10.90 us | no regression observed |
| 50-ID string equality | Throughput | 23,893 ops/s | 23,619 ops/s | -1.1% |
| 50-ID string equality | p50 / p95 / p99 / p99.9 | 39.81 / 48.13 / 78.66 / 198.53 us | 40.51 / 48.51 / 71.42 / 174.72 us | p99 -9.2%; p99.9 -12.0% |

The primary-key path is unchanged and serves as a regression control. The 50-ID query stays below
the Roaring threshold, preserving the prior tree path. Results are engine-only and exclude gRPC
transport.

An attempted full five-million-record gRPC comparison was stopped before measurement because the
benchmark configuration reached its bounded mutable-storage capacity during ingestion. It produced
no valid before/after numbers and is not included as performance evidence.

## Decision

Use the adaptive architecture:

- mmap open-addressed hash mapping for primary `key -> record reference` lookup;
- Roaring-style postings for large/clustered integer document-ID sets and Boolean set operations;
- inline, sparse delta, or dense bitmap postings when their data shape is more efficient;
- adaptive per-request candidates: `BTreeSet` below 4,096 IDs and Roaring at/above the threshold;
- no heap `HashSet` or Roaring replacement in the primary-key path.

The focused benchmark is reusable as `integer-set-bench` in the `srotara-benchmarks` crate.

## Verification

- 8 `srotara-index` unit tests passed, including every mmap posting representation.
- 6 `srotara-engine` tests passed, including adaptive promotion/demotion and Boolean results.
- 4 real-server query integration tests passed, covering equality, arrays, null, nested Boolean
  expressions, stale postings, ranges, residuals, pagination, TTL, corruption, and restart.
- 3 real-server correlated-query-batch tests passed, including bounded admission and cancellation.
- Clippy with warnings denied and formatting/diff checks passed.
- Cargo-deny license, source, and duplicate-version policy checks passed. Its advisory gate remains
  red on the pre-existing Wasmtime 36.0.12 `RUSTSEC-2026-0222` advisory, unrelated to this change.
