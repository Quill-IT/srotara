# Srotara: Product, POC, Source-Available, and Financial Plan

**Date:** July 19, 2026  
**Status:** Initial product and validation plan

## Executive conclusion

This is a **conditional go**.

A generic "cache with attribute indexes" is not sufficiently differentiated: Redis, Hazelcast, Ignite, Aerospike, and Geode already overlap substantially. The stronger product is:

> A source-available, source-aware, queryable cache that turns databases and external APIs into automatically hydrated, indexed, low-latency serving layers.

The differentiators should be declarative hydration, freshness visibility, API-source support, predictable cost, and simple operations—not merely faster key retrieval.

---

# 1. Requirements for a widely adopted, financially viable product

## 1.1 Product positioning

The product should let customers declare:

- Where data originates
- What its schema is
- Which fields are indexed
- How it can be queried
- How and when it is refreshed
- How stale it may become
- What should happen when the source is unavailable

Example:

```yaml
collection: products

source:
  type: postgres
  table: products

key: product_id

fields:
  product_id: string
  category: string
  price: decimal
  available: boolean
  updated_at: timestamp

indexes:
  - fields: [category]
  - fields: [price]
  - fields: [category, available]

freshness:
  ttl: 15m
  stale_while_revalidate: 1h
  refresh_on_miss: true
```

## 1.2 Core data requirements

The production product must support:

- Key-value retrieval
- JSON/document values
- Schema validation
- Strings, numbers, booleans, timestamps, and arrays
- Equality indexes
- Numeric and timestamp range indexes
- Set-membership indexes
- Composite indexes
- Boolean `AND`, `OR`, and `NOT`
- Sorting, limits, and cursor-based pagination
- Field projection
- Per-record TTL
- Collection-level expiration policies
- Atomic record-and-index updates
- Automatic index cleanup after expiration or eviction
- Online index creation and rebuilding
- Query timeouts and cost limits
- Protection against unbounded scans

Joins, analytics, full-text search, and vectors should not be initial requirements.

## 1.3 Hydration requirements

Hydration should be the principal differentiation.

The system should support:

- Read-through hydration on cache misses
- Initial bulk loading
- Scheduled background refresh
- Stale-while-revalidate
- Refresh-ahead
- Negative caching
- Request coalescing or single flight
- Source request batching
- Retry policies
- Circuit breakers
- Rate-limit protection
- Per-source concurrency limits
- Authentication and secret management
- Source version or database LSN tracking
- Freshness metadata returned with results
- Dead-letter handling for failed updates
- Optional CDC-based synchronization

Priority connectors:

1. HTTP/REST
2. PostgreSQL
3. Generic gRPC
4. SQL Server
5. MySQL
6. Kafka/Debezium
7. MongoDB and SaaS platforms later

Redis already provides sophisticated secondary indexing and database CDC integration, so supporting external APIs particularly well provides a more credible opening:

- [Redis Query Engine](https://redis.io/query-engine/)
- [Redis Data Integration](https://redis.io/docs/latest/operate/rdi/)

## 1.4 Distributed-system requirements

The first production architecture should have:

- Sharding through consistent or rendezvous hashing
- Replication factor from one to three
- Availability-zone-aware replica placement
- Primary-replica data replication
- Asynchronous replication as the cache default
- CP control plane using Raft
- Versioned schemas and index definitions
- Automatic leader election and failover
- Online node addition and removal
- Online rebalancing
- Replica and index-lag visibility
- Backup and restore
- Rolling upgrades
- Documented RPO and RTO guarantees

Do not initially promise arbitrary selectable CAP modes. Start with:

- CP control plane
- Highly available, eventually consistent cache data plane
- Primary reads for read-your-writes behavior
- Strong consistency as a later per-collection capability

## 1.5 Performance requirements

Performance should be measured under realistic workloads:

- p50, p95, p99, and p99.9 latency
- Mixed reads, writes, and filtered queries
- Index-update overhead
- Memory per record
- Memory per index
- Replication lag
- Failover latency
- Index rebuilding
- Cluster rebalancing
- Hydration latency
- Cost per million operations
- Cost per 100 GB of indexed data

A meaningful commercial advantage would be at least one of:

- 2× throughput at matched p99 latency
- 30–50% lower infrastructure cost
- 30–50% less memory for representative indexed workloads
- Much simpler hydration and freshness management
- Substantially more stable tail latency during failures and maintenance

## 1.6 API requirements

- Native gRPC data API
- REST data and administration APIs
- OpenAPI specification
- Protocol versioning
- Java, Go, Python, Node.js, and .NET clients
- Streaming query results
- Health, readiness, and diagnostics endpoints
- Optional Redis/RESP compatibility for common operations
- Redis/Valkey migration and import tools

## 1.7 Cloud and operational requirements

- OCI containers
- Kubernetes operator
- Helm charts
- Terraform modules
- EKS and AKS support
- S3 and Azure Blob backups
- AWS KMS and Azure Key Vault
- AWS IAM and Microsoft Entra integration
- TLS and mutual TLS
- Prometheus and OpenTelemetry
- Grafana dashboards
- Structured logs
- Automated capacity recommendations

Support installation on both AWS and Azure, but initially operate the managed service on only one cloud.

## 1.8 Source-available licensing requirements

Selected license: **Server Side Public License, Version 1 (SSPL v1.0)**, subject to final legal review before the first public distribution. The repository must include the official license text verbatim and must not use an “or later version” grant unless explicitly approved.

SSPL v1.0 is a source-available license and has not been approved by the Open Source Initiative. Product, repository, website, and sales language must therefore use **source-available**, not **open source**, when describing this project.

The repository should include:

- Stable public roadmap
- `README.md`
- `LICENSE`
- `CONTRIBUTING.md`
- `SECURITY.md`
- Code of conduct
- Architecture documentation
- Public issue tracker
- Reproducible benchmark suite
- Compatibility policy
- Release cadence
- Signed releases and software bill of materials
- Transparent vulnerability reporting
- Telemetry disabled by default or explicitly opt-in

The source-available version must be genuinely usable in production. Monetization should come from managed operations and enterprise capabilities, not from making the community edition unusable.

## 1.9 Commercial requirements

Free/source-available:

- Core server
- Schemas and indexes
- Query engine
- Basic hydration
- Sharding and replication
- Kubernetes deployment
- Connector SDK
- Monitoring

Commercial:

- Managed cloud
- Managed connectors
- Autoscaling and automated rebalancing
- Cross-region operation
- Fleet management
- SSO and advanced RBAC
- Audit logs
- Private networking
- Compliance and FIPS
- Enterprise backup policies
- SLA and support

Target economics:

- Managed gross margin: eventually 75–80%
- Enterprise gross margin: above 85%
- CAC payback: below 18 months
- Annual customer churn: below 10%
- Net revenue retention: above 110%
- No customer above 15% of revenue

---

# 2. POC requirements

The POC should demonstrate the unique product thesis, not attempt to build the complete distributed platform.

## 2.1 Recommended POC stack

Because performance and memory usage are core claims:

- Rust for the server and storage/index engine
- Tokio asynchronous runtime
- Tonic for gRPC
- Axum for REST
- JSON or MessagePack document representation
- Roaring bitmaps for equality and set indexes
- Ordered structures for range indexes
- Docker for packaging
- Prometheus/OpenTelemetry instrumentation

Go would accelerate development, but Rust gives the POC stronger performance and memory-efficiency credibility.

## 2.2 POC Phase A: source-available queryable cache

Target duration: approximately 8–12 weeks.

Must support:

- Single server
- Collections
- Explicit JSON schemas
- String, integer, decimal, boolean, and timestamp fields
- Key-based `put`, `get`, and `delete`
- Equality indexes
- Numeric range indexes
- Composite queries through index intersection
- `AND` and `OR`
- TTL and index cleanup
- Limit and cursor pagination
- gRPC API
- REST API
- Schema and index administration
- Prometheus metrics
- Docker image
- Rust, Python, or Java sample client
- Reproducible benchmark harness

## 2.3 POC hydration

Implement two reference connectors:

- HTTP/REST
- PostgreSQL

Demonstrate:

- Read-through hydration
- Request coalescing
- Stale-while-revalidate
- Negative caching
- Retries and circuit breaker
- Source rate limiting
- Freshness timestamp returned with every hydrated result
- Basic background refresh

## 2.4 POC correctness requirements

- Record writes and index changes are atomic
- Expired records never remain in query results
- Updates remove old index entries
- Schema violations produce clear errors
- Cursor pagination cannot duplicate or omit unchanged results
- Randomized property tests compare indexed results with full-scan results
- No index drift after at least ten million randomized operations
- Clean crash and restart behavior if persistence is included

## 2.5 POC benchmark dataset

Use at least one million documents with:

- Five indexed attributes
- High- and low-cardinality strings
- Numeric ranges
- Boolean fields
- Expiring records
- Mixed reads, writes, and filtered queries

Benchmark against Redis Search at matched hardware and durability settings.

POC target goals—not public promises—should include:

- Key retrieval p99 below 2 ms on the selected test system
- Selective filtered-query p99 below 10 ms
- Stable latency during continuous writes
- At least a 30% cost or memory advantage, or 2× throughput at matched latency, on one meaningful workload
- Correct results under concurrent updates
- Reproducible results through a public script

## 2.6 POC partner demonstration

The demo should show:

1. Define a product schema.
2. Connect PostgreSQL or an external REST service.
3. Hydrate one million records.
4. Query by category, availability, and price range.
5. Update the source and show freshness propagation.
6. Simulate a source outage.
7. Continue serving stale-but-identified data.
8. Recover and refresh automatically.
9. Compare performance and memory usage with Redis Search.
10. Show latency, hit rate, source calls, and freshness on a dashboard.

## 2.7 Explicitly out of scope for Phase A

- Multi-region active-active
- Strongly consistent distributed queries
- Full SQL
- Joins
- Full-text search
- Vector search
- Arbitrary aggregations
- Complete Redis compatibility
- Autoscaling
- Enterprise authentication
- Every database connector

## 2.8 POC Phase B: partner pilot

Only begin after Phase A attracts credible partner interest.

Add:

- Three-node cluster
- Basic sharding
- Replication factor two or three
- Asynchronous replication
- Failure detection
- Primary promotion
- Replica-lag metrics
- Kubernetes deployment
- Persistent snapshots
- Rolling restart demonstration

The POC must be labeled experimental and not production-ready.

## 2.9 Partner package

Prepare:

- Two-page product brief
- Ten-minute recorded demonstration
- Architecture document
- Reproducible benchmark report
- Competitive comparison
- Source-available license and governance statement
- Security model
- Product roadmap
- Design-partner program
- Estimated customer ROI calculator
- Clear list of experimental limitations

---

# 3. Source-available POC development approach

The POC can be developed incrementally:

1. Finalize the POC PRD and acceptance tests.
2. Create the repository structure, add the verbatim SSPL v1.0 license text, and complete legal review.
3. Define schema, query, and connector interfaces.
4. Build the storage and TTL engine.
5. Implement indexes and query planning.
6. Add gRPC and REST.
7. Add REST and PostgreSQL hydration.
8. Add correctness and property tests.
9. Add observability and dashboards.
10. Build the Redis comparison benchmark.
11. Package with Docker.
12. Produce documentation and partner demonstration materials.

The first implementation milestone should be:

```text
Create collection
→ define indexed fields
→ insert JSON documents
→ execute an indexed filter
→ verify correct TTL cleanup
→ expose latency and memory metrics
```

---

# 4. ROI if the product is widely adopted

The following is an illustrative operating model, not a guaranteed financial return.

## 4.1 Base wide-adoption case

By year five:

- Approximately 4,000–5,000 active organizations
- Approximately 400 paid customers
- Blended annual contract value around $35K–$40K
- Annual revenue around $14M
- Gross margin around 80%
- Annual operating profit around $5.5M
- Required capital approximately $3M
- Five-year cumulative operating profit approximately $5.2M

Operating ROI:

```text
$5.2M cumulative profit ÷ $3M capital = approximately 173%
```

Expected cumulative operating break-even: approximately month 49–51.

## 4.2 Outcome range

| Outcome | Year-five revenue | Capital | Five-year cumulative profit | Operating ROI |
|---|---:|---:|---:|---:|
| Slow conversion | $4M | $4M | $(1M) | -25% |
| Solid adoption | $8–10M | $3–3.5M | $1–3M | 30–100% |
| Wide adoption | $14M | $3M | $5.2M | About 170% |
| Breakout adoption | $25M | $3.5M | $12M | About 340% |

This excludes taxes, financing, acquisition value, and dilution.

The model works only if source-available adoption converts into paid managed-service and enterprise customers. Popularity without conversion can create substantial support costs and little revenue.

---

# 5. Steps from source-available success to financial success

## Phase 1: Validate the problem

**Timeline:** Months 0–3

- Interview 20–30 platform engineers.
- Identify existing hydration, invalidation, and query problems.
- Obtain five design partners.
- Validate willingness to pay.
- Define benchmark workloads from real customer data shapes.

Investment gate:

- Do not spend heavily on distributed replication without at least three credible paid-pilot commitments.

## Phase 2: Build and release the POC

**Timeline:** Months 3–9

- Release under SSPL v1.0 after legal review.
- Publish transparent benchmarks.
- Provide a five-minute quickstart.
- Create examples around PostgreSQL and external APIs.
- Recruit initial contributors.
- Collect opt-in operational telemetry.
- Track production usage rather than stars.

Success criteria:

- Five design partners
- Three paid pilots
- Ten external production experiments
- Independent benchmark reproduction
- At least three external contributors

## Phase 3: Establish source-available product-market fit

**Timeline:** Months 9–18

- Strengthen documentation and SDKs.
- Add Kubernetes deployment.
- Introduce basic clustering.
- Build a public roadmap.
- Publish customer case studies.
- Address operational problems before adding broad query features.
- Establish predictable releases and security response.

Success criteria:

- 100 production organizations
- Ten public customer references
- Strong 90-day deployment retention
- Organic installation growth above 8% monthly
- At least $100K–$250K ARR

## Phase 4: Launch paid AWS offering

**Timeline:** Months 12–24

Start with one commercial path:

- Managed AWS service or BYOC control plane
- $500–$2,000 monthly entry pricing
- Consumption or indexed-capacity expansion
- Private networking
- Automated backups
- Managed upgrades
- SLA and support

Do not initially spread operational resources across multiple managed clouds.

## Phase 5: Add enterprise monetization

**Timeline:** Months 18–30

Offer:

- $25K–$75K annual enterprise contracts
- SSO and RBAC
- Audit logging
- Advanced security
- Managed connectors
- Fleet management
- Premium support
- Architecture and migration services

Use services to accelerate early revenue, but keep services below approximately 15% of mature revenue.

## Phase 6: Build a repeatable sales funnel

The funnel should be:

```text
Source-available discovery
→ successful local deployment
→ production deployment
→ operational complexity or scale
→ managed-cloud trial
→ paid account
→ enterprise expansion
```

Track:

- Active production organizations
- Time to first successful query
- 30-, 90-, and 180-day retention
- Cluster deployments
- Managed-service trials
- Trial-to-paid conversion
- Average contract value
- Expansion revenue
- Support cost per customer
- Infrastructure margin per tenant

## Phase 7: Expand to Azure

**Timeline:** Months 24–36, after AWS sales are repeatable

- AKS support
- Azure networking and Entra integration
- Azure Blob backups
- Azure Marketplace
- Managed Azure service
- Cross-cloud disaster recovery later

## Phase 8: Protect financial performance

Before accepting any pricing:

```text
Customer revenue
> 3.3 × direct infrastructure and support cost
```

This generally protects a 70% gross margin.

Pay special attention to index amplification:

```text
effective capacity =
(data size + index size)
× replication factor
```

A 100 GB customer dataset can require 450–900 GB of effective capacity once indexes and replication are included. Pricing only raw data would be dangerous.

---

# 6. Final success conditions

The product becomes financially attractive if all five conditions are true:

1. It solves hydration and freshness problems better than Redis plus custom code.
2. Its performance or TCO advantage is material and independently reproducible.
3. Developers can adopt it in minutes with low migration risk.
4. The source-available product is trusted and genuinely production-usable.
5. Managed operations, connectors, and enterprise controls convert adoption into recurring revenue.

The next concrete deliverable should be the POC product-requirements document, repository architecture, API specification, and benchmark plan.
