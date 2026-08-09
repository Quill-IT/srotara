# INT64 single-field streaming — Linux container diagnostic

Date: 2026-08-09  
Host: Docker Desktop Linux VM on Windows; `linux/amd64`, 4 CPU limit, 12 GiB limit  
Dataset: deterministic SCM reference, 100k and 1M records  
Method: closed loop, one outstanding lookup per worker, one long-lived bidirectional stream per
worker, 3 s warmup, 5 s measurement, five repetitions, every response decoded and checked

This is a controlled local Linux diagnostic rather than a dedicated bare-metal release benchmark.
The unary and streaming cells used the same optimized server, deterministic key sequence, mmap
layout, blocking engine dispatch, correctness checks, and resource limits. Connection setup was
outside the timed interval. Streaming therefore isolates repeated HTTP/2 RPC initiation and repeated
collection/field encoding; it does not measure pipelining with multiple outstanding lookups.

| Keys | Workers | Path | Median ops/s | p50 µs | p95 µs | p99 µs | p99.9 µs | Errors |
|---:|---:|---|---:|---:|---:|---:|---:|---:|
| 100k | 1 | INT64 unary | 5,616.8 | 166 | 246 | 352 | 720 | 0 |
| 100k | 1 | INT64 stream | 8,936.0 | 100 | 159 | 233 | 457 | 0 |
| 100k | 16 | INT64 unary | 22,007.0 | 509 | 1,234 | 2,371 | 22,607 | 0 |
| 100k | 16 | INT64 stream | 35,474.4 | 397 | 887 | 1,575 | 3,031 | 0 |
| 100k | 32 | INT64 unary | 21,856.2 | 1,053 | 2,537 | 22,015 | 24,591 | 0 |
| 100k | 32 | INT64 stream | 35,668.0 | 839 | 1,631 | 2,579 | 5,399 | 0 |
| 1M | 1 | INT64 unary | 5,758.0 | 162 | 242 | 344 | 688 | 0 |
| 1M | 1 | INT64 stream | 8,911.0 | 98 | 158 | 222 | 440 | 0 |
| 1M | 16 | INT64 unary | 22,034.2 | 513 | 1,163 | 2,121 | 23,199 | 0 |
| 1M | 16 | INT64 stream | 35,123.0 | 396 | 905 | 1,701 | 3,479 | 0 |
| 1M | 32 | INT64 unary | 22,930.6 | 1,038 | 2,155 | 21,615 | 23,951 | 0 |
| 1M | 32 | INT64 stream | 35,417.4 | 841 | 1,626 | 2,851 | 8,527 | 0 |

| Keys | Workers | Throughput change | p99 change | p99.9 change |
|---:|---:|---:|---:|---:|
| 100k | 1 | +59.1% | -33.8% | -36.5% |
| 100k | 16 | +61.2% | -33.6% | -86.6% |
| 100k | 32 | +63.2% | -88.3% | -78.0% |
| 1M | 1 | +54.8% | -35.5% | -36.0% |
| 1M | 16 | +59.4% | -19.8% | -85.0% |
| 1M | 32 | +54.5% | -86.8% | -64.4% |

## Decision

Retain `GetInt64Fields`. The gain is repeatable in every measured cell, there were no correctness
errors, and the largest improvement is in saturated tail latency. The stream remains ordered and
bounded and continues to use the same mmap-native primary lookup and typed engine errors.

The earlier PostgreSQL 18 comparison measured 18,668.6, 83,191.2, and 81,595.2 ops/s at one, 16,
and 32 workers. Relative to the 1M streaming results, PostgreSQL remains approximately 2.10×, 2.37×,
and 2.30× faster in those separately executed local runs. Protocol and durability semantics differ,
so this is a remaining-path indicator rather than a universal product ranking.

Proceed to a minimal RESP3 point-read prototype. Benchmark RESP with one outstanding request and
bounded pipeline depths against both unary and streaming gRPC. Do not replace canonical Protobuf or
add general Redis compatibility unless the adapter provides a repeatable material gain without
weakening authentication, routing, backpressure, typed values, or operational bounds.

Raw reports are in `benchmark-results/linux-int64-primary-profile-current/stream-*.json`.
