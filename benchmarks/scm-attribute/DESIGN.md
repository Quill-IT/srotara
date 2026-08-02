# SCM attribute-serving benchmark design

## Problem and workload

The supplied SCM use case performs repeated reference lookups inside an item-by-attribute loop.
This benchmark models two reference sets: 522 weekly calendar members covering ten years and
100,000 deterministic item members carrying code, class, and rank. It measures primary-key lookup, exact string
lookup, and an inclusive numeric/date range. Timed responses project only the key and return at
most 100 rows.

The primary comparison is one prepared PostgreSQL query versus one Srotara RPC on the same Windows
host. A separate planning-screen scenario compares 256 sequential prepared PostgreSQL lookups,
one PostgreSQL set-based lookup, and one Srotara correlated batch. Those results are labeled
separately because they answer different architectural questions.

## Prior art examined

| System | Pattern | Advantages | Costs and failure behavior |
|---|---|---|---|
| PostgreSQL 18 | B-tree primary and secondary indexes, parameter binding, planner statistics, and `EXPLAIN` | Mature equality/range access, transactional source of truth, index-only scans when visibility permits | Each independent client request still pays protocol, scheduling, and execution overhead; heap/index pages consume shared buffers and OS cache |
| Redis/Valkey | Client pipelining and multiplexing amortize request/response round trips | Much lower round-trip amplification for independent commands | Requires explicit correlation/bounds; an oversized pipeline can increase buffering and tail latency |
| Srotara | Mmap dictionaries/postings/range runs plus bounded completion-ordered correlated gRPC batches | Direct mapped access, bounded projections, one request for many independent queries | Wide candidate sets and many immutable generations can increase read amplification; maintenance must be measured and bounded |

Primary references:

- PostgreSQL 18 indexes: <https://www.postgresql.org/docs/18/indexes.html>
- PostgreSQL 18 `EXPLAIN`: <https://www.postgresql.org/docs/18/sql-explain.html>
- PostgreSQL 18 `ANALYZE`: <https://www.postgresql.org/docs/18/sql-analyze.html>
- Redis command pipelining: <https://redis.io/docs/latest/develop/using-commands/pipelining/>
- Srotara equality postings: `docs/adr/0004-phase-3-equality-postings.md`
- Srotara range runs: `docs/adr/0005-phase-4-range-ttl-pagination.md`
- Srotara correlated batches: `docs/adr/0006-phase-5-correlated-query-batches.md`

## Selected method

Both systems receive the same logical rows and equivalent indexes. Every exact query parameter in
the measured set is executed once before timing, making the reported calls explicitly warm. The application uses persistent
connections, parameter binding, deterministic query inputs, equal projections, equal result limits,
the same client concurrency, and a warmup excluded from measurements. PostgreSQL is analyzed after
loading and every timed SQL shape is captured with machine-readable `EXPLAIN`. Srotara is cleanly
restarted after ingestion so the measured path uses recovered mapped files.

Correctness is a gate: representative results from both systems are decoded and compared before
timing. The report records throughput, p50, p95, p99, p99.9, errors, Srotara RSS/mapped bytes,
relation/index sizes, versions, configuration, and query plans.

## Rejected alternatives

- Comparing an unindexed PostgreSQL scan with an indexed Srotara query would manufacture an
  advantage and was rejected.
- Starting a new PostgreSQL process or gRPC channel per operation would primarily measure setup
  overhead and was rejected.
- Reporting only averages was rejected because tail latency is the user-visible constraint.
- Presenting correlated Srotara batching as equivalent to one SQL statement was rejected; the
  report includes both sequential and set-based PostgreSQL screen paths.

## Verification and impact analysis

The single-server Srotara fast path is a loopback gRPC call into the local storage/index engine;
no coordinator or network partition is introduced. Collection, schema, key, and document identity
remain unchanged. The benchmark is read-only after ingestion, uses idempotent deterministic keys,
and introduces no replication, failover, stale-read, or CAP contract. A future partitioned run must
route the same collection-scoped keys and compare complete results with the single-server oracle.

Verification consists of the real PostgreSQL server, the real compiled Srotara server, public gRPC
driver calls, a clean Srotara restart, cross-system result comparison, plan inspection, and the
recorded latency/resource report.

## Native application-client decision

The original Python comparison was useful for correctness but constrained the Srotara path with
synchronous Python workers, JSON decoding, and one outstanding request per thread. It could not
establish whether the application client or the server was saturated. The native comparison uses
one Rust/Tokio executable for both systems so runtime and scheduling differences are reduced.
Its deterministic key permutation is coprime with the declared 100,000/1,000,000-item populations,
and a unit test proves complete coverage of the default 100,000-item population.

| Decision question | Answer |
|---|---|
| Problem and workload | Serve 100,000 warm SCM item members on a four-core/16-GB server. The application issues primary-key, unique string-index, 100-row range, and 256-item planning-screen reads. Reads are latency-sensitive and the benchmark performs no writes or maintenance. |
| Systems examined | PostgreSQL prepared/indexed access, Redis/Valkey pipelining, and Srotara gRPC unary/batch access, using the primary references above plus the gRPC performance guidance recorded in ADR 0011. |
| Relevant patterns | PostgreSQL uses persistent connections, prepared statements, B-tree access, and set-oriented array predicates. Redis-style clients reuse connections and bound multiplexing/pipelines. Srotara reuses independent HTTP/2 channels and provides bounded `BatchGetDocuments`. |
| Selected pattern | Use one Tokio process, one persistent connection/channel per worker, one outstanding operation per worker, equal key-only projections, timed response decoding, deterministic inputs, and alternating path order across five repetitions. |
| Rejected alternatives | A Python-versus-Rust headline comparison, per-request connections, unindexed PostgreSQL, omitting response decoding, and comparing only Srotara batching with sequential SQL were rejected. The report includes PostgreSQL's set-based control. |
| Verification | Every timed response is decoded and checked. A real-server integration test exercises Srotara key, equality, range, and batch paths. The reproducible local run uses real PostgreSQL and Srotara services and writes all repetitions plus median summaries. |

The single-server fast path has no coordinator: the client connects directly to the local Srotara
gRPC service. Keys remain scoped by the `SCMItemMember` collection. This read-only benchmark adds no
ordering, retry, replication, failover, stale-read, or CAP behavior. A future cluster run must use
the same logical operations while recording routing, topology epoch, retry, and freshness metadata.

Closed-loop measurements locate capacity but may exhibit coordinated omission. The result is not a
latency SLO. After the capacity knee is located, the existing open-loop client must validate fixed
arrival rates below and around that knee.
