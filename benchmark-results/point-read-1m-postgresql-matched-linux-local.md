# One-million-key point read: Srotara versus PostgreSQL 18

Date: 2026-08-09  
Environment: Docker Desktop Linux VM on Windows, `linux/amd64`  
Dataset: 1,000,000 deterministic SCM rows/documents, keys 1 through 1,000,000  
Resources: Srotara and PostgreSQL each limited to 4 CPUs and 12 GiB  
Method: 16 long-lived client connections, 2 s warmup, 5 s measurement, five interleaved
repetitions, prepared/native point reads, response decoding and deterministic correctness inside
the timed interval

PostgreSQL 18 used an unlogged table and its primary-key B-tree. Srotara used the mmap-native INT64
primary-key path through the bounded bidirectional gRPC dispatcher. The same Rust comparison client
generated the key sequence for both. Connection setup and dataset loading were excluded from the
timed interval. Every timed response was decoded and checked; all measurements completed with zero
errors.

At depth 4, both clients were allowed four outstanding independent reads per connection.
PostgreSQL's extended protocol supports pipelining but executes the statements sequentially on each
connection. Srotara may complete dispatcher work out of order and correlates responses by sequence.
This compares equal application demand through each native protocol; it does not assert identical
internal scheduling, storage, or durability semantics.

| Depth | Engine | Median reads/s | p50 | p95 | p99 | p99.9 | Errors |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | Srotara gRPC stream | 58,572.6 | 250 us | 516 us | 656 us | 1,005 us | 0 |
| 1 | PostgreSQL prepared PK | 78,469.6 | 111 us | 361 us | 656 us | 30,383 us | 0 |
| 4 | Srotara gRPC stream | 123,931.0 | 329 us | 1,010 us | 1,856 us | 23,087 us | 0 |
| 4 | PostgreSQL prepared PK pipeline | 78,850.0 | 237 us | 1,363 us | 3,171 us | 54,143 us | 0 |

## Interpretation

- At depth 1, PostgreSQL is 34.0% faster in throughput. It has better p50 and p95, equal p99, and a
  much worse p99.9 in this run.
- At depth 4, Srotara is 57.2% faster in throughput. PostgreSQL retains the better p50, while
  Srotara has 25.9% lower p95, 41.5% lower p99, and 57.4% lower p99.9.
- Srotara improves 111.6% from depth 1 to depth 4. PostgreSQL is effectively flat at this already
  saturated 16-connection workload.
- Srotara's five depth-4 samples remain between 122.9k and 126.8k reads/s. PostgreSQL ranges from
  58.1k to 105.4k reads/s, so the median advantage is repeatable within the run but PostgreSQL has
  substantial run-to-run variability that warrants a bare-metal confirmation.

The container limits and PostgreSQL row count/index plan were verified externally. The raw report's
Srotara `mapped_bytes` counter reports only 424 bytes for the active benchmark generation and does
not represent total process mappings. Therefore these results are accepted as a controlled
throughput/latency diagnostic, not as the final heap/mapped/RSS release gate. A follow-up resource
profile should sample process RSS, private heap, mapped file bytes, allocation rate, and page faults
during the timed phase.

Raw reports:

- `linux-point-read-dispatcher/matched-1m-depth-1.json`
- `linux-point-read-dispatcher/matched-1m-depth-4.json`

Prior-art basis:

- [PostgreSQL 18 protocol pipelining](https://www.postgresql.org/docs/18/protocol-flow.html)
- [tokio-postgres pipelining behavior](https://docs.rs/tokio-postgres/latest/tokio_postgres/#pipelining)
