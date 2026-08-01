# ADR 0010: Phase 9 partition routing and distributed query

- Status: accepted
- Date: 2026-07-26

## Context

Phase 9 introduces stable virtual partitions, topology discovery, smart-client routing, gateway
scatter/gather, and bounded distributed reduction. It does not introduce replicas, automatic
failover, consensus, or online repartitioning. The design must preserve the direct mmap-native
single-server path and must never disguise incomplete results as complete.

Primary documentation from established systems informed the design:

- [Redis Cluster](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/) uses a
  stable hash-slot space, client-cached routing, explicit redirection, and configuration epochs.
- [Aerospike data distribution](https://aerospike.com/docs/database/learn/architecture/clustering/data-distribution)
  deterministically maps keys to partitions and lets clients retain the partition map for a
  single-hop data path.
- [Hazelcast partitioning](https://docs.hazelcast.com/hazelcast/5.1/architecture/data-partitioning)
  gives partitions stable identities, while its
  [query model](https://docs.hazelcast.com/hazelcast/5.1/query/predicate-overview) executes predicates
  on members and combines results at the requester rather than shipping the full data set.
- [gRPC flow control](https://grpc.io/docs/guides/flow-control/) and
  [cancellation](https://grpc.io/docs/guides/cancellation/) require bounded producer/consumer
  handoff and cancellation propagation through the coordinator fan-out.

## Decision

1. A cluster has an immutable UUID and partition count. Ownership changes advance a nonzero,
   monotonic topology epoch; changing the partition count creates a different cluster identity.
2. Typed primary keys are domain-separated and hashed by `xxh3-64-v1`, then reduced modulo the
   fixed virtual-partition count. String, signed-integer, and byte keys cannot collide merely by
   having the same byte representation.
3. Every topology snapshot is complete and validates exactly one primary owner per partition,
   stable node identities, explicit public and inter-node endpoints, the hash algorithm, and the
   cluster UUID. Clients reject malformed, foreign-cluster, and regressing snapshots.
4. Smart clients discover from seeds, cache snapshots, route key operations directly, and refresh
   on a bounded topology-change response. Gateways use the same routing contract. A request is
   retried only when its idempotency and deadline permit it; redirects are bounded.
5. Query planning prunes to one partition only when equality on the collection primary-key field
   is logically mandatory. Otherwise the coordinator fans out to the complete partition set.
6. Each partition executes the existing local mmap-native planner and returns only a bounded page
   of projected rows plus stable `(partition_id, document_id)` identities. The coordinator reduces
   in deterministic identity order, deduplicates by that identity, applies the global limit, and
   signs an epoch-bound cursor. It never merges by response arrival order.
7. Fan-out concurrency, buffered partition pages, retries, response channels, and deadlines are
   bounded. Dropping a client request cancels pending remote work and sets local cooperative
   cancellation signals.
8. Complete results are the default. An unavailable partition or epoch change fails the query.
   Partial results require an explicit request policy and carry `complete=false`, missing partition
   identities, and per-partition errors. Partial results are never cached as complete.
9. With no replicas in this phase, primary and read-your-writes consistency are equivalent.
   Availability/stale-replica reads fail explicitly as unsupported; they never silently weaken.
10. Partition identity is persisted in every partition-local Storage Format V1 file and checked on
    recovery. Catalog and topology/control-plane files remain server-global with partition zero.
11. Production inter-node endpoints require mTLS and are separate from public/admin listeners.
    Development plaintext remains restricted to loopback.

## CAP and failure behavior

Phase 9 has one primary per partition and no failover. During a partition or node failure, complete
queries choose consistency and fail; explicitly partial queries choose availability while exposing
incompleteness. Topology metadata is versioned but statically supplied in this milestone; therefore
there is no claim of a consensus-backed control plane. Split ownership or conflicting epochs fail
closed. Replication, leader election, and online ownership transfer remain later work.

## Performance consequences

Single-server mode constructs no topology watcher, channel pool, fan-out task, or distributed
cursor. Cluster point operations retain a direct one-hop path. Distributed query network volume is
bounded by partition count times the requested page size, and reduction retains at most the global
limit plus one logical row after deduplication. Benchmarks must separately report local execution,
coordinator overhead, fan-out latency, bytes transferred, heap/RSS, and p50/p95/p99/p99.9.

## Verification

- Golden and property tests for typed-key hashing across supported targets and partition counts.
- Topology corruption, duplicate/missing ownership, foreign-cluster, epoch-regression, redirect-loop,
  and endpoint validation tests.
- Reducer tests for out-of-order arrival, duplicate identities, exact limit, cursor continuation,
  epoch changes, cancellation, timeout, and explicit partial results.
- Real 3-node and 5-node process tests for discovery, direct routing, gateway pruning/fan-out,
  deterministic results, node loss, bounded retry, backpressure, and recovery.
- A distributed-query benchmark with a brute-force correctness oracle and before/after baselines.
