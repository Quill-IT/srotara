# Srotara use cases and target customers

- **Status:** Product discovery and post-performance go-to-market proposal
- **Date:** July 27, 2026
- **Commercial assumption:** Customer acquisition begins only after the throughput, tail-latency,
  memory-efficiency, and operational-stability gates in this document are met.

## Executive recommendation

Position Srotara as a **source-available, durable attribute-filtering cache** for applications that
repeatedly select a small set of eligible records from a much larger, frequently changing data set.
The strongest workloads combine typed equality, range, array-membership, and custom predicates and
need predictable low latency without keeping the complete indexed data set in application heap.

Do not position Srotara as a generic Redis replacement, a primary system of record, a full-text or
vector search engine, or a general analytics database. Those messages obscure its strongest current
advantage: a persistent, mmap-native serving layer optimized for bounded attribute filtering.

The first commercial motion should seek three paid design partners with real production-shaped data.
That is also the evidence gate required by `FIN-005` before investing further in full clustering.

## Product fit and current boundary

After performance qualification, Srotara can provide:

- Typed document collections with primary-key, equality, range, array-membership, residual, and
  sandboxed WebAssembly predicate evaluation.
- Durable mmap-native records and indexes, bounded mutable deltas, restart recovery, TTL, online
  compaction, and index rebuild.
- Deterministic pagination, correlated query batches, projections, quotas, TLS/mTLS, role-based
  access, audit events, and production packaging.
- Static partition ownership, smart-client routing, bounded scatter/gather, global reduction, and
  explicit complete or partial clustered-query results.

The present milestone does **not** provide source hydration/connectors, replication, automatic
failover, consensus membership, online rebalancing, SQL, or managed-cloud operations. Use cases that
depend on those capabilities require an application-owned ingestion path and failure fallback until
the relevant roadmap work is complete.

## Prioritized use cases

| Priority | Use case | Typical filter | Primary customer value | Initial buyer |
|---|---|---|---|---|
| 1 | Offer, feature, or benefit eligibility | Tenant, region, plan, segment, date, limits, and custom rules | Remove repeated database joins and application-side filtering from an interactive request | VP/Head of Engineering, Personalization or Growth platform lead |
| 1 | Marketplace, fulfillment, or dispatch matching | Service area, capability, availability, capacity, price, and time window | Produce a small candidate set quickly while operational attributes change | CTO, Marketplace/Logistics engineering lead |
| 1 | Entitlement and policy-data candidate lookup | Principal, tenant, resource type, role, environment, and expiry | Keep large or dynamic authorization context close to the decision path | Platform/Security engineering lead |
| 2 | Product and inventory availability filtering | Channel, location, category, stock state, price, and delivery window | Offload high-volume browse and availability reads from the commerce database | Digital commerce or inventory platform lead |
| 2 | Device, endpoint, or fleet selection | Tenant, model, firmware, health, geography, tags, and last-seen time | Select deployment, maintenance, or alert cohorts without scanning the operational store | IoT/Fleet platform lead |
| 2 | Game session, lobby, or server selection | Region, mode, skill band, capacity, latency band, and version | Bound matchmaking candidate discovery during bursty demand | Online services or game platform lead |
| 3 | AdTech audience candidate filtering | Campaign, geography, consent, segment, frequency, and budget | Support high-cardinality, low-latency targeting with efficient indexed capacity | Ad platform engineering lead |
| 3 | Fraud or risk candidate pre-filtering | Account/device traits, geography, amount band, velocity state, and rule version | Narrow candidates before a rules engine or model performs the final decision | Risk platform engineering lead |

Priority 3 workloads should be pursued only after Srotara proves exceptional p99/p99.9 behavior,
update throughput, and high availability. They have demanding correctness and operational
requirements and well-established incumbents.

### 1. Offer, feature, or benefit eligibility

An application receives a customer and request context, then asks which offers or product features
are eligible. Srotara filters cached definitions by tenant, geography, plan, segment, active time
window, and business attributes. A WebAssembly predicate can express a bounded rule that is not
covered by built-in operators.

The authoritative offer configuration remains in the customer's database or configuration system.
Srotara is the serving layer. The application must define its behavior when cached data is stale or
unavailable; high-impact eligibility decisions should fail closed or query the source of truth.

**Best early customer:** A multi-tenant SaaS, subscription, benefits, travel, or commerce platform
that currently runs repeated joins or maintains custom Redis sets for every eligibility dimension.

### 2. Marketplace, fulfillment, or dispatch matching

A marketplace or logistics application must find eligible providers, workers, facilities, vehicles,
or fulfillment locations. A typical request filters by region, supported service, availability,
capacity, price band, certifications, and time window, then returns a bounded candidate set for a
separate ranking or optimization step.

Srotara should not perform route optimization or final assignment. It accelerates the candidate
generation stage, where typed secondary indexes and bounded fan-out are a natural fit.

**Best early customer:** A B2B marketplace or logistics SaaS with frequent state changes, a clear
candidate-generation bottleneck, and an existing event or API path that can keep the cache updated.

### 3. Entitlement and policy-data candidate lookup

Policy engines often need external attributes such as group membership, entitlements, resource
ownership, tenant boundaries, and expiry. Srotara can provide a durable, indexed cache of this
context and return the relevant records to a dedicated policy engine. It must not be marketed as the
policy engine or the source of truth.

This use case is particularly attractive for self-hosted or private-network deployments because the
current server already includes TLS/mTLS, roles, quota isolation, separate administration access,
and fail-closed production configuration.

**Best early customer:** A regulated or enterprise SaaS platform with too much dynamic policy data
for tokens, repeated network lookups on the authorization path, and an explicit stale-data policy.

### 4. Product and inventory availability filtering

Commerce applications repeatedly filter products or stock positions by location, channel,
availability, category, price, and delivery constraints. Srotara can offload these selective reads
and absorb browse bursts while the commerce database remains authoritative.

Initial pilots should avoid promising globally current inventory or accepting orders solely from a
cache result. The checkout path must revalidate stock against the system of record until replication,
freshness tracking, and failover guarantees are production-qualified.

### 5. Device, endpoint, and fleet cohorts

Operations teams frequently select devices by model, software version, health, geography, tenant,
tags, or last-seen time. Srotara can create bounded target cohorts for deployments, maintenance, and
notifications without running full scans against the device registry.

This is a good fit when the application already consumes telemetry or state-change events. It is not
a replacement for the telemetry time-series store or the device registry.

## Ideal customer profile

Qualify customers primarily by workload, not company size or industry.

### Must-have characteristics

A strong design partner has all or most of these traits:

- A user-facing or machine-to-machine path with a strict latency SLO.
- Repeated multi-attribute filtering over a mutable document set.
- Queries that return a bounded result from a selective candidate set.
- A database, external API, or service that remains the authoritative data source.
- Material database load, memory cost, or engineering effort caused by the current serving layer.
- The ability to replay a sanitized production-shaped data set and traffic mix for evaluation.
- A platform team able to operate a source-available service and integrate through gRPC or Rust.
- Tolerance for an early product with static partition topology and no automatic failover, or a
  pilot architecture that falls back to the source of truth.

### Organizational target

The best initial organizations are engineering-led SaaS and digital platforms with a dedicated
platform, data-infrastructure, commerce, marketplace, security, IoT, or online-services team. A
useful account should have enough query volume or indexed data for the bottleneck to be economically
meaningful, but does not need to be a global hyperscaler.

The buying group normally includes:

- **Economic buyer:** CTO, VP Engineering, or Head of Platform seeking lower infrastructure cost,
  more predictable latency, or faster product delivery.
- **Technical champion:** Principal/Staff Engineer or platform lead who owns the current cache,
  database read path, or custom indexing code.
- **Daily user:** Backend, platform, reliability, or data-infrastructure engineer.
- **Approver:** Security, compliance, architecture, and procurement for production deployment.
- **Business stakeholder:** Product, marketplace, inventory, risk, or operations owner whose SLO is
  affected by candidate-selection latency.

### Disqualifying conditions

Do not prioritize an opportunity when:

- The workload is only primary-key session or token caching; mature key-value caches are simpler.
- The requirement is full-text relevance, vector similarity, geospatial search, joins, or analytics.
- The filtered data is rarely reused, the query is inherently a full scan, or results are unbounded.
- The cache would become the authoritative ledger, order system, or source of irreversible decisions.
- Production requires automatic failover, online rebalancing, active-active multi-region writes, or
  selectable strong consistency before those capabilities exist.
- The customer cannot provide a representative benchmark or quantify current latency and cost.
- Java, Go, Python, Node.js, .NET, REST, or SQL support is mandatory before client/API roadmap work.
- The customer requires an OSI-approved open-source license; Srotara is source-available under
  SSPL v1.0, subject to final legal review.

## Competitive displacement

The initial sales conversation should begin with the customer's current pain, not a brand-by-brand
feature contest. Srotara is worth evaluating when the customer currently uses one of these patterns:

- Many manually maintained Redis sets, sorted sets, or duplicated keys to emulate attribute indexes.
- Application-side filtering after fetching a broad set of records from a cache or database.
- Repeated transactional-database joins or expensive read replicas for an interactive serving path.
- A search cluster used primarily for exact typed filtering, with operational complexity that is not
  justified by full-text or relevance requirements.
- A heap-heavy in-process index that has slow restart, duplicated state across application replicas,
  or unacceptable resident-memory cost.

Srotara should win only when a reproducible customer workload demonstrates better tail latency,
throughput, effective indexed-data cost, operational behavior, or engineering simplicity. Feature
checklists alone are not evidence of an advantage.

## Performance and production-readiness gates

Do not begin broad production selling until the following gates pass on equivalent hardware with
security enabled. Public claims must use reproducible results and preserve raw artifacts.

1. **Correctness:** Zero result differences from the reference model across ten million randomized
   mutations and all supported predicate types.
2. **Representative scale:** At least one million documents and five indexed fields, including high-
   and low-cardinality values, ranges, arrays, TTL, replacements, and deletes.
3. **Latency:** Primary-key p99 below 2 ms and selective-query p99 below 10 ms for limits at or below
   100 on the documented local test network, with p50, p95, p99, and p99.9 reported.
4. **Commercial advantage:** At least 2x throughput at matched p99 or 30% lower effective
   memory/infrastructure cost on one partner-relevant workload against a properly configured
   comparison system.
5. **Headroom:** Sustained throughput at least 2x the design partner's measured peak while meeting
   its error and tail-latency SLO; this is a pilot safety margin, not a universal public claim.
6. **Mixed traffic:** Passing 90/10 read/write and 70/20/10 key/query/write workloads with continuous
   expiration and the customer's expected update bursts.
7. **Maintenance stability:** Bounded tail-latency impact during sealing, compaction, index rebuild,
   recovery, and WebAssembly compilation/execution.
8. **Memory honesty:** Heap, RSS, mapped bytes, allocation rate, page faults, disk I/O, and index
   amplification reported separately for warm and cold-page-cache tests.
9. **Cluster behavior:** Point routing, all-partition fan-out, skew, slow/unavailable partitions,
   cancellation, partial-result labeling, and coordinator resource bounds measured at the intended
   node and partition counts.
10. **Operational endurance:** A production-shaped soak test of at least 72 hours without index
    drift, unbounded growth, resource leaks, or unexplained p99/p99.9 degradation.
11. **Recovery and security:** Restart, crash recovery, corruption isolation, authentication,
    authorization, quotas, audit safety, TLS/mTLS, and package installation pass with the same build
    used for the benchmark.

## Design-partner and pilot motion

Recruit three paid design partners, one from each Priority 1 pattern if possible. A four-to-six-week
pilot should use the following sequence:

1. Capture the existing architecture, source of truth, data shape, query mix, peak concurrency,
   mutation rate, cache-miss behavior, latency SLO, infrastructure cost, and failure policy.
2. Agree on one narrow candidate-selection path and a representative sanitized replay data set.
3. Run the existing system and Srotara on equivalent hardware with equivalent durability and
   security. Preserve configuration and raw benchmark results.
4. Shadow production traffic or replay recorded requests without putting Srotara on the critical
   path. Compare result correctness and freshness.
5. Progress to a bounded production canary with an explicit fallback and rollback owner.
6. Convert only if the agreed correctness, latency, throughput, cost, and operability criteria pass.

Pilot success should produce a referenceable workload definition, before/after economics, a list of
missing product capabilities, and a credible paid-production commitment. A benchmark win without a
production owner is not sufficient validation.

## Discovery questions

Use these questions to qualify an opportunity:

1. Which request path is too slow, expensive, or difficult to operate today?
2. What attributes are filtered, and what percentage of the data becomes a candidate or result?
3. What are peak and sustained query, write, and expiration rates?
4. What are the p99 and p99.9 SLOs, result limits, and payload sizes?
5. Where is the source of truth, how does data change, and how stale may a result be?
6. What happens when the serving cache, a partition, or the source is unavailable?
7. How much RAM, compute, storage, and engineering time does the current solution consume?
8. Which client languages, deployment targets, security controls, and compliance requirements block
   production adoption?
9. Can the customer provide a sanitized production-shaped data and traffic replay?
10. Who owns a canary, fallback, rollout, and paid-production decision?

## Messaging

Recommended one-line message:

> Srotara is a source-available, durable attribute-filtering cache that turns large operational data
> sets into bounded, low-latency candidate queries without requiring the full index to live in
> application heap.

Avoid claims such as "the fastest cache," "drop-in Redis replacement," "strongly consistent
cluster," "highly available," or "automatic source-aware cache" until the corresponding evidence or
feature is complete. The longer-term source-aware hydration message in the product plan becomes the
primary differentiation only after connectors, freshness metadata, and source-failure policies are
implemented and qualified.

## Market evidence and references

These sources validate the workload categories, not Srotara's readiness or competitive superiority:

- [AWS database caching patterns](https://docs.aws.amazon.com/whitepapers/latest/database-caching-strategies-using-redis/caching-patterns.html)
  describes cache-aside and write-through tradeoffs, including source round trips, hit rate, and
  database-read reduction.
- [AWS guidance on reducing database demand with caching](https://docs.aws.amazon.com/prescriptive-guidance/latest/optimize-costs-microsoft-workloads/net-caching.html)
  connects read-heavy caching with lower database sizing and read-replica costs.
- [Redis real-time inventory](https://redis.io/solutions/real-time-inventory/) demonstrates demand for
  low-latency, indexed inventory and availability queries in retail.
- [Aerospike AdTech](https://aerospike.com/solutions/industry/adtech/) demonstrates the extreme
  latency, throughput, freshness, identity, personalization, and fraud workloads in the later-stage
  AdTech segment.
- [Open Policy Agent external-data guidance](https://www.openpolicyagent.org/docs/external-data)
  explains why authorization systems cache or replicate external context while retaining another
  system as the source of truth.

## Review trigger

Review this document after the first reproducible performance comparison, after each design-partner
pilot, and whenever hydration, replication/failover, dynamic topology, or a new client/API becomes
production-qualified. Move a use case up or down only from measured workload and conversion evidence.
