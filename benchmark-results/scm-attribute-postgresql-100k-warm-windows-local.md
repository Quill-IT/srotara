# SCM reference lookup benchmark - 100,000 warm items

**Run date:** August 1, 2026
**Status:** Complete, zero query errors, PostgreSQL/Srotara correctness samples matched
**Raw result:** `benchmark-results/scm-attribute-postgresql-100k-warm-windows-local.json`

## Warm-call method

- Dataset: 522 time members and 100,000 item members.
- Every exact parameter in the 2,000-operation measured set was executed once on the same backend
  before timing that workload.
- All 100 exact planning-screen batches were executed once before measuring the same 100 screens.
- Four concurrent clients were used for key/string/range workloads.
- PostgreSQL used persistent prepared connections and confirmed indexed plans.
- Srotara used four Tokio worker threads, CPU affinity `{0,1,2,3}`, and a 16 GiB process-memory cap.
- This is a warm-call-set test. It is not a cold-page-cache or full-storage-residency test.

## Fully prewarmed single-request results

| Workload | PostgreSQL p50 | Srotara p50 | PostgreSQL p99 | Srotara p99 |
|---|---:|---:|---:|---:|
| Time key | 193 us | 365 us | 438 us | 1,191 us |
| Time string index | 201 us | 733 us | 417 us | 1,334 us |
| Time date range | 113 us | 416 us | 268 us | 4,297 us |
| Item key | 202 us | 368 us | 478 us | 8,789 us |
| Item string index | 197 us | 402 us | 426 us | 1,397 us |
| Item numeric range | 253 us | 1,058 us | 501 us | 2,019 us |

PostgreSQL remained faster for every isolated indexed lookup, including after exact-parameter
prewarming.

## Fully prewarmed planning-screen result

Each screen performs 256 unique item-code string-index lookups.

| Path | p50 | p99 | Screens/s |
|---|---:|---:|---:|
| PostgreSQL - 256 sequential prepared queries | 13,519 us | 14,415 us | 74.34 |
| PostgreSQL - one set-based query | 511 us | 935 us | 1,868.13 |
| Srotara - one correlated 256-query batch | 12,375 us | 13,040 us | 80.70 |

Against sequential PostgreSQL round trips, the Srotara correlated batch reduced p50 by 8.5%,
reduced p99 by 9.5%, and increased screen throughput by 8.6%. PostgreSQL's set-based query remained
far faster than both.

## Resource observations

- Srotara post-query RSS: 190,197,760 bytes.
- Srotara peak working set: 597,168,128 bytes.
- Srotara storage directory: 4,616,766,104 bytes, dominated by fixed preallocated recovery/mutable
  structures rather than the logical 100,000-row dataset.

## Conclusion

Reducing the item dataset and pre-executing every measured request removed cold-call ambiguity.
The result still supports only a modest Srotara advantage over many sequential database round trips;
it does not show an advantage over isolated indexed PostgreSQL calls or set-based SQL.
