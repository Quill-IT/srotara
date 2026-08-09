# INT64 primary-key read: Srotara vs PostgreSQL 18

Date: 2026-08-09  
Environment: Docker Desktop Linux VM on Windows, `linux/amd64`  
Dataset: 1,000,000 deterministic SCM rows/documents  
Client: the same optimized Rust comparison process  
Srotara: 4 CPU / 12 GiB container; cache-async; one active 1 GiB generation  
PostgreSQL: 4 CPU / 12 GiB container; PostgreSQL 18; primary-key B-tree; prepared statement  
Method: closed loop, one outstanding unary operation per worker, 3 s warmup, 5 s measurement,
five repetitions, response decoding and deterministic correctness inside the timed interval

This is a controlled local comparison, not a dedicated bare-metal release benchmark. Server
measurements are sequential, but PostgreSQL and Srotara have different protocols, durability
semantics, and storage architectures; the result describes this application path rather than a
universal product ranking.

| Workers | Path | Median ops/s | p50 µs | p95 µs | p99 µs | p99.9 µs | Errors |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | PostgreSQL prepared PK | 18,668.6 | 48 | 85 | 139 | 303 | 0 |
| 1 | Srotara existing typed unary | 5,227.0 | 173 | 263 | 378 | 728 | 0 |
| 1 | Srotara INT64 one-field unary | 5,396.8 | 172 | 253 | 362 | 707 | 0 |
| 16 | PostgreSQL prepared PK | 83,191.2 | 106 | 302 | 547 | 32,671 | 0 |
| 16 | Srotara existing typed unary | 22,369.2 | 510 | 986 | 1,576 | 25,231 | 0 |
| 16 | Srotara INT64 one-field unary | 21,478.6 | 519 | 1,184 | 2,289 | 24,223 | 0 |
| 32 | PostgreSQL prepared PK | 81,595.2 | 214 | 561 | 991 | 37,727 | 0 |
| 32 | Srotara existing typed unary | 20,764.8 | 1,073 | 2,493 | 24,095 | 27,071 | 0 |
| 32 | Srotara INT64 one-field unary | 22,590.2 | 1,045 | 2,089 | 22,943 | 25,487 | 0 |

Relative to Srotara's new INT64 one-field path, PostgreSQL delivered 3.46×, 3.87×, and 3.61×
the throughput at 1, 16, and 32 workers. Srotara p99 was 2.60×, 4.18×, and 23.15× PostgreSQL's.

## Interpretation

- Srotara's sampled mapped primary resolution is about 1.3 microseconds and remains flat from
  100k to 1M keys. A B-tree/B+tree cannot explain or close a 100–1,000+ microsecond end-to-end gap.
- The INT64 one-field API reduces projection and response construction and produced +3% to +7%
  throughput in five of six isolated Srotara A/B cells. In this interleaved cross-product run its
  16-worker result was lower, so small saturated-path changes remain order-sensitive.
- Srotara saturates near 21k–23k unary operations/s on four CPUs. At 32 workers, requests queue and
  p99 expands to about 23 ms. PostgreSQL saturates near 82k–83k/s and keeps p99 near 1 ms.
- The next performance target is the gRPC admission/dispatch/executor path and repeated unary RPC
  initiation. Storage-index replacement and lock-free publication are not supported by the profile.

## Structural decisions

1. Keep the mmap hash primary index for equality reads. B-tree/B+tree remains appropriate for
   ordered/range access, not this single-key path.
2. Keep `GetInt64Field` because it is bounded, reusable, and usually beneficial, while documenting
   the one tail-latency exception.
3. Do not add a heap key-to-ID map. Native integer keys are stack-encoded; string and byte keys are
   hashed for slot selection but their original bytes are verified to prevent collision errors.
4. Do not add a lock-free state view until concurrent maintenance profiling attributes at least 5%
   of p99 or 10% of engine time to the state lock.
5. Do not change immutable primary slots without a forced-seal/restart profile showing the mapped
   document-table hop is material. Active primary slots already contain direct record references.
6. Continue the adaptive dense-integer format as a V2 prototype: direct addressing won the dense
   microbenchmark, while sparse keys must fall back to the V1 hash.

Raw reports: `benchmark-results/linux-int64-primary-profile-current/postgresql-1m-*.json`.
