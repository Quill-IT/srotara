# ADR 0001: Phase 0 server lifecycle and repository foundation

**Status:** Accepted for Phase 0  
**Date:** July 25, 2026

## Problem and workload

Phase 0 needs a fast, bounded gRPC lifecycle surface that is safe by default, starts without a
cluster coordinator, prevents two processes from owning one data directory, and can be tested
through the same generated driver surface future applications will use.

The lifecycle path is expected to serve frequent health checks with stable tail latency.
It performs no storage scans and allocates only bounded request/response metadata.

## Prior art reviewed

- Tonic's official `tonic-health` service pairs a `HealthReporter` with the standard
  `grpc.health.v1.Health` server. Srotara uses this interoperable health protocol in addition to
  explicit product liveness/readiness methods.
- Redis protected mode and bind guidance make unsafe remote exposure an explicit operator
  decision. Srotara starts from the stricter Phase 0 rule: plaintext is accepted only on loopback
  in development mode.
- RocksDB obtains an operating-system lock so only one process opens a database directory.
  Srotara likewise holds an exclusive OS file lock for the entire server lifetime rather than
  trusting a stale PID file.

Primary references:

- https://docs.rs/tonic-health/latest/tonic_health/server/fn.health_reporter.html
- https://redis.io/docs/latest/operate/oss_and_stack/management/security/
- https://github.com/facebook/rocksdb/wiki/Basic-Operations

## Decision

- Use Tonic with a versioned `srotara.v1` package.
- Serve standard gRPC health and explicit lifecycle methods from one listener.
- Bind to loopback by default and reject every plaintext non-loopback listener.
- Reject plaintext production mode even on loopback; TLS implementation remains a later
  security phase.
- Lock `<data_dir>/LOCK` using an OS advisory exclusive lock and keep the file handle alive.
- Use a bounded concurrency limit, message-size limits, and per-request timeout at the server
  boundary.
- Start locally without cluster membership, routing, or consensus.
- Delay every persistent file-format decision until Phase 1; Phase 0 writes only the lock file
  and an optional readiness-discovery file outside canonical storage.

## Rejected alternatives

- A PID file alone can become stale after a crash and does not establish ownership.
- Binding to all interfaces in development makes accidental exposure too easy.
- A custom-only health API would prevent standard gRPC health tooling from working.
- A heap-native placeholder catalog would create a migration path that conflicts with the
  mmap-native storage requirement.

## Verification

- Real-process integration tests cover readiness, graceful shutdown, invalid configuration,
  exclusive locking, security defaults, deadlines, malformed/oversized requests, crash cleanup,
  and parallel isolated startup.
- The lifecycle load client records throughput plus p50, p95, p99, and p99.9 latency.
- Native Windows x64 and Linux x64 workflows build, test, package, extract, and smoke-test the
  same commit.

## Cluster and CAP impact

The single-server path calls lifecycle state directly and adds no coordinator or network hop
beyond the client RPC itself. `node_id`, API version, capabilities, and future topology
capability identifiers are stable strings. No data consistency choice is introduced because
Phase 0 stores no user records. Cluster health aggregation is deferred and must not replace
per-node readiness.

## Mmap impact

There is no canonical persistent data in Phase 0. This avoids creating heap structures that
would later need replacement. The data-directory lock is operational metadata, not an engine
record or index format.

