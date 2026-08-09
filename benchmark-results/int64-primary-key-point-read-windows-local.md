# INT64 primary-key point-read evaluation — Windows local

- Date: 2026-08-08
- Host authority: Windows x64 functional diagnostic; not a portable product claim
- Path: real release server, public gRPC `GetDocument`, typed `INT64` key, typed Protobuf response
- Dataset: 300 deterministic SCM records in one active mmap generation
- Projection: primary-key field only
- Correctness: every timed response decoded and checked; zero errors

## Change

Before this change, `DocumentEngine::get` canonicalized every primary key into a new owned
`Vec<u8>`. An `INT64` point read therefore allocated an eight-byte vector before hashing.

After this change, `STRING` and `BYTES` borrow request-owned bytes and `INT64` uses an eight-byte
stack value. The seeded XXH3 hash, full-key verification, document identity, record resolution,
partition hash, persistent files, and recovery behavior are unchanged.

Key-encoding allocation rate is therefore:

| Path | Before | After |
|---|---:|---:|
| Ordinary single-key `GetDocument(INT64)` | 1 heap allocation/read | 0 heap allocations/read |

The complete gRPC request still performs other bounded allocations in transport, projection, and
response construction.

## Stable fixed-load result

Each binary used one closed-loop client, a three-second warmup, five measured repetitions of five
seconds each, and the same release client binary. This is the below-saturation single-key latency
test and is the accepted comparison for this change.

| Metric | Before | After | Change |
|---|---:|---:|---:|
| Median throughput | 8,681.4 ops/s | 8,705.4 ops/s | +0.28% |
| Throughput range | 8,646.8–8,797.8 | 8,602.6–8,828.8 | overlapping |
| p50 | 105 µs | 105 µs | 0% |
| p95 | 165 µs | 165 µs | 0% |
| p99 | 230 µs | 236 µs | +2.6% latency |
| p99.9 | 425 µs | 426 µs | +0.2% latency |
| Errors | 0 | 0 | unchanged |

Machine-readable reports:

- `int64-primary-key-point-read-windows-local/before-single-client.json`
- `int64-primary-key-point-read-windows-local/after-single-client.json`

The result shows no material end-to-end speedup or regression. Removing an eight-byte allocation
is too small relative to local gRPC and response work to move latency measurably.

## Saturation control and rejected noisy run

A 16-client, five-repetition control produced 61,258 ops/s before and 55,143 ops/s after, but the
ranges overlapped substantially: 55,126–61,669 before and 54,433–62,037 after. Both blocks slowed
during later repetitions. The raw reports are retained as `before-16-client-control.json` and
`after-16-client-control.json`, but the block medians are not accepted as evidence for a small
allocation change.

An exploratory 20,000-key run was also rejected as performance evidence. Its first baseline
repetition reached 55,540 ops/s while later baseline repetitions fell to 14,713–18,723 ops/s; the
after block remained near 59,797 ops/s. A reverse-order baseline control immediately returned to
approximately 61,000 ops/s, proving that the apparent multi-fold gain was environmental.

## Memory, storage, and I/O impact

- Persistent mapped bytes and file count are identical because no file layout or generation policy
  changed.
- Heap work is reduced by exactly one small temporary allocation per ordinary point read.
- The Windows comparison harness does not expose allocator bytes, mapped virtual bytes, page
  faults, or server RSS in its JSON schema. Those values are therefore not fabricated here.
- Cold-mapping behavior is unchanged because the same index and record pages are accessed.
- Write, seal, compaction, recovery, and replication inputs are unchanged.

## Decision

Keep the allocation-free point-read key view. It removes avoidable work without changing external
semantics or causing a material regression in the stable real-server test.

Do not interpret this result as evidence for a direct-address table or B+tree. A dense integer
direct-address format remains a separate V2 design requiring density bounds, sparse fallback,
format/version work, cold-mapping tests, and recovery/compaction evidence. A B+tree remains a poor
default for exact-key reads because the existing hash lookup is bounded and does not need ordered
traversal.
