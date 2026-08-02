# Native SCM application comparison - 100,000 warm items

**Run date:** August 1, 2026
**Status:** Complete; five repetitions; zero timed errors
**Raw result:** `artifacts/scm-attribute/native-results.json`

## Method

- One Rust/Tokio application drove both systems.
- Sixteen persistent Srotara HTTP/2 channels and sixteen persistent PostgreSQL connections were
  established before timing.
- Each worker kept one request outstanding. Each path ran for two warmup seconds and five measured
  seconds, repeated five times with alternating path order.
- Every response was decoded and checked against deterministic expected item IDs inside the timed
  interval.
- The deterministic key permutation has a complete 100,000-item cycle; a regression test verifies
  that every item is reachable before the sequence repeats.
- Key-only projection was used. The planning screen contained 256 item keys.
- Srotara ran with four Tokio workers, CPU affinity 0-3, and a 16-GiB process limit. The existing
  machine-wide PostgreSQL service retained its host-default CPU and memory configuration.
- This closed-loop Windows run locates application-path capacity. It is diagnostic, can exhibit
  coordinated omission, and is not an equal-resource or Linux-authoritative product claim.

## Median results

| Workload/path | Operations/s | Logical item lookups/s | p50 | p95 | p99 | p99.9 |
|---|---:|---:|---:|---:|---:|---:|
| Item key - Srotara | 45,063 | 45,063 | 320 us | 623 us | 922 us | 2,215 us |
| Item key - PostgreSQL | 102,712 | 102,712 | 153 us | 225 us | 270 us | 361 us |
| Item string index - Srotara | 39,334 | 39,334 | 352 us | 766 us | 1,156 us | 3,363 us |
| Item string index - PostgreSQL | 86,866 | 86,866 | 179 us | 269 us | 323 us | 422 us |
| Item range, 100 rows - Srotara | 15,356 | 15,356 | 890 us | 1,530 us | 2,671 us | 30,175 us |
| Item range, 100 rows - PostgreSQL | 57,057 | 57,057 | 262 us | 427 us | 539 us | 734 us |
| 256-item screen - Srotara batch | 5,544 | 1,419,264 | 2,575 us | 4,203 us | 8,423 us | 47,487 us |
| 256-item screen - PostgreSQL sequential | 372 | 95,181 | 43,039 us | 45,375 us | 46,015 us | 46,591 us |
| 256-item screen - PostgreSQL set-based | 53,339 | 13,654,682 | 281 us | 445 us | 581 us | 874 us |

## Interpretation

- The matched native client disproves the earlier apparent isolated-key advantage. PostgreSQL
  delivered 2.28 times Srotara's median key throughput and 3.41 times lower p99 latency.
- Srotara batching delivered 14.91 times the screen throughput of 256 sequential PostgreSQL calls.
  Its screen p99 was 5.46 times lower. This is the immediately usable application advantage.
- PostgreSQL's one set-based array query remained 9.62 times faster than the Srotara batch and had
  14.50 times lower p99 latency. The benchmark must retain this control.
- The batch result shows that amortizing gRPC is valuable: Srotara resolved approximately 1.42
  million logical keys per second through `BatchGetDocuments`. The remaining gap is inside batch
  lookup, projection/JSON construction, per-result metadata/envelope construction, and transport.
- String and range paths need engine optimization before they support a PostgreSQL latency claim.
  Srotara's range and batch p99.9 values also show tail outliers that require open-loop profiling.

Srotara RSS increased from 62,357,504 to 292,225,024 bytes as mapped pages became resident. The
process mapping-entry RSS sum remained 4,646,379,520 bytes. PostgreSQL aggregate RSS across eleven
service processes changed from 769,966,080 to 770,220,032 bytes. These categories are not directly
equivalent, but they preserve the observed resource evidence.

## Next engineering gate

Profile and optimize a dedicated batch read path that pins one collection/read view, resolves the
projection once, avoids per-document JSON and unused metadata, and returns compact typed fields.
Then rerun this exact native comparison and an open-loop arrival-rate ladder on an equal-resource
Linux host. The target remains at least two times throughput at matched p99 on one partner-relevant
workload, not merely a win over sequential database round trips.
