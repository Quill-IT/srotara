# SCM reference lookup benchmark - 1 million items

**Run date:** August 1, 2026
**Status:** Complete, zero query errors, PostgreSQL/Srotara correctness samples matched
**Raw result:** `benchmark-results/scm-attribute-postgresql-1m-windows-local.json`

## Configuration

- PostgreSQL 18.4 on `127.0.0.1:5432`, prepared parameterized queries, analyzed tables.
- Srotara release server on loopback, four Tokio worker threads, CPU affinity `{0,1,2,3}`,
  hard process-memory limit 16 GiB.
- Client concurrency: four workers.
- Per workload: 200 warmup operations followed by 2,000 measured operations per backend.
- Query projection: key only; query limit: 100.
- Warm Srotara mappings after a clean shutdown/restart (restart readiness: 4,656 ms).
- No cold-page-cache run was performed.

## Dataset

| Collection/table | Rows | Indexed paths |
|---|---:|---|
| Time member | 522 | week key, fiscal-year string, start/end date |
| Item member | 1,000,000 | item key, class string, assortment-rank numeric |

PostgreSQL `EXPLAIN (FORMAT JSON)` confirmed an index or index-only scan for every timed query.
Sixteen deterministic samples per workload were compared across the two systems before timing.

## Matched single-request results

Latency is end-to-end from the Python client over loopback. Lower latency is better; higher
throughput is better.

| Workload | PostgreSQL p50 | Srotara p50 | PostgreSQL p99 | Srotara p99 | PostgreSQL ops/s | Srotara ops/s |
|---|---:|---:|---:|---:|---:|---:|
| Time key | 155 us | 663 us | 1,035 us | 2,392 us | 8,868 | 5,197 |
| Time string index | 173 us | 1,310 us | 1,808 us | 4,239 us | 9,299 | 2,638 |
| Time date range | 234 us | 801 us | 1,729 us | 2,764 us | 9,890 | 4,214 |
| Item key | 228 us | 666 us | 1,738 us | 2,715 us | 9,985 | 4,878 |
| Item string index | 231 us | 1,057 us | 1,965 us | 4,642 us | 8,633 | 3,104 |
| Item numeric range | 245 us | 1,094 us | 473 us | 2,220 us | 12,213 | 3,311 |

PostgreSQL won every isolated matched lookup on this same-host workload. This result does not
support a claim that Srotara is intrinsically faster than PostgreSQL for individual indexed reads.

## Planning-screen result: 256 indexed string lookups

This separately labeled scenario tests the round-trip pattern described by the SCM use case.

| Path | p50 | p99 | Screens/s |
|---|---:|---:|---:|
| PostgreSQL - 256 sequential prepared queries | 14,053 us | 16,577 us | 70.64 |
| PostgreSQL - one set-based query | 2,953 us | 3,580 us | 330.94 |
| Srotara - one correlated 256-query batch | 12,288 us | 13,019 us | 81.31 |

Against 256 sequential PostgreSQL round trips, Srotara's correlated batch reduced p50 by 12.6%,
reduced p99 by 21.5%, and increased screen throughput by 15.1%. An optimized set-based PostgreSQL
query remained much faster than both. The defensible Srotara advantage here is round-trip
amortization for independent queries that cannot be expressed as one SQL set operation.

## Resource observations

- Srotara post-query RSS: 568,459,264 bytes; peak working set: 981,774,336 bytes.
- Srotara storage directory: 5,001,378,448 bytes. This includes preallocated mutable/recovery
  files and immutable generations, not only logical document bytes.
- PostgreSQL `item_member` total relation size (table plus indexes): 171,270,144 bytes.
- PostgreSQL aggregate RSS was 765,714,432 bytes across 11 processes, but that is a server-wide
  figure and is not directly comparable with the single Srotara process.
- Srotara's `GetStorageStatus` reported only 696 mapped bytes/one mapped file while the storage
  directory and process mappings were much larger. Treat that metric as incomplete for this run.

## Conclusion

The run proves correctness and a modest correlated-batch advantage over sequential database
round trips. It does not prove a general latency or storage-efficiency advantage over a properly
indexed, set-oriented PostgreSQL implementation. The next useful experiment is the real planning
screen query mix, especially independent lookups that cannot be collapsed into one SQL statement,
with an agreed p99 threshold and a cold-page-cache run.
