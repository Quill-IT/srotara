# Srotara Server - Detailed Product and POC Requirements

**Document version:** 0.2  
**Date:** July 19, 2026  
**Status:** Draft for architecture review and POC implementation  
**Related document:** `srotara-product-plan.md`

## 1. Executive summary

The product is a source-available, source-aware, queryable cache server. It stores documents by key, indexes selected document attributes, supports indexed filtering through native APIs and SQL, and can hydrate or refresh data from databases and external services.

The product must not be positioned merely as a faster Redis replacement. Its primary value proposition is:

> Define a schema, connect a source, select indexes and freshness rules, and immediately expose a low-latency, queryable serving layer.

The recommended architecture is:

- Rust server and storage engine
- CPU-first execution
- Immutable memory-mapped data and index segments
- Small mutable in-memory write layer
- Native gRPC API and simple REST API
- Apache DataFusion SQL wrapper
- Safe built-in expression language
- Sandboxed WebAssembly for advanced user-defined predicates, scoring, and projections
- Smart clients that discover cluster topology from bootstrap servers
- CP control plane and an initially AP, primary-replica cache data plane
- Security-by-default production profile aligned to OWASP ASVS 5.0.0 Level 2, with Level 3 assurance for high-risk control-plane and execution boundaries

The POC should prove indexed query correctness, hydration, extensibility, mmap-based memory efficiency, SQL access, secure operation, and reproducible performance. It should not initially implement multi-region active-active replication, arbitrary distributed transactions, full Redis compatibility, vector search, or GPU execution.

## 2. Requirement terminology

Priority definitions:

- **P0:** Required for the first source-available POC.
- **P1:** Required for a partner pilot or first production beta.
- **P2:** Required for a broadly adopted production product.
- **P3:** Optional or future differentiation.

Normative terms:

- **Must:** Required for the stated phase.
- **Should:** Expected unless evidence supports a different implementation.
- **May:** Optional.

Product terms:

- **Collection:** Named group of documents sharing a schema and cache policy.
- **Document:** Keyed value containing typed fields and metadata.
- **Source:** External database or service used to hydrate or refresh documents.
- **Native query:** Product-specific structured query API.
- **Candidate set:** Document IDs identified by indexes before residual predicates run.
- **Residual predicate:** Logic evaluated after index candidate selection.
- **Computed index:** Index whose value is derived from an expression rather than a stored field.
- **Bootstrap server:** Any reachable server used by a client to discover the cluster.
- **Effective capacity:** Data plus indexes, multiplied by the replication factor.

## 3. Goals and non-goals

### 3.1 Product goals

| ID | Priority | Requirement | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|
| GOAL-001 | P0 | Provide low-latency key and indexed-attribute retrieval in one server. | A client can create a collection, insert documents, retrieve by key, and filter using at least equality and numeric range indexes. | Redis combines key access with secondary indexing through Redis Search. Hazelcast provides indexed `IMap` predicates and SQL. Aerospike provides primary-key access and secondary indexes. |
| GOAL-002 | P0 | Make source-aware hydration a first-class capability. | A cache miss can invoke a configured HTTP or PostgreSQL source and store the result with freshness metadata. | Apache Ignite supports read-through and write-through cache stores. Geode uses cache loaders. Redis Data Integration focuses on snapshot and CDC synchronization. |
| GOAL-003 | P0 | Minimize resident RAM through a larger-than-memory design. | The POC can query a data set larger than its configured application memory budget using mmap-backed immutable segments. | Garnet provides a larger-than-memory storage tier and read cache. Aerospike commonly keeps data on SSD while retaining indexes or metadata in memory or flash. Redis Enterprise offers RAM/flash tiering in selected configurations. |
| GOAL-004 | P0 | Support both native queries and SQL without implementing two unrelated engines. | Native and SQL queries compile into a shared logical plan and produce equivalent results. | Ignite uses Apache Calcite for SQL over its distributed storage. Hazelcast provides SQL and predicate APIs over the same data. Couchbase exposes SQL++ over JSON collections. |
| GOAL-005 | P1 | Allow safe user-defined search logic. | Users can register a constrained expression or sandboxed Wasm function with CPU, time, memory, and capability limits. | Redis embeds sandboxed Lua and Redis Functions. Aerospike provides non-Turing-complete expressions and Lua UDFs for selected operations. Couchbase supports SQL++ and JavaScript UDFs. Hazelcast supports predicates and server-side entry processors. |
| GOAL-006 | P1 | Provide simple cluster bootstrap and smart routing. | Clients connect using two or more seed addresses, obtain topology, and route requests directly to shard owners. | Redis clients use `CLUSTER SHARDS` plus `MOVED` redirection. Aerospike clients connect to seed hosts, discover nodes, and maintain the partition map. Hazelcast smart clients discover members and route to partition owners. |
| GOAL-007 | P2 | Be deployable on AWS and Azure without separate data-plane implementations. | The same server binary and storage format run on EKS and AKS; cloud-specific behavior is isolated behind integrations. | Redis Cloud operates across major clouds. Hazelcast and Ignite use cloud discovery and Kubernetes integrations. Garnet supports memory, local storage, and Azure storage abstractions. |

### 3.2 Non-goals for the POC

| ID | Excluded capability | Reason | Competitor context |
|---|---|---|---|
| NONGOAL-001 | Full SQL compatibility | Full SQL, joins, transactions, and optimizer behavior would dominate the POC. | Ignite and Couchbase have invested in full SQL engines for years. The POC will use a deliberately restricted dialect. |
| NONGOAL-002 | Multi-region active-active | Conflict resolution and global index convergence are separate major projects. | Redis Enterprise uses CRDT-based active-active databases. Aerospike distinguishes multi-site clustering from asynchronous XDR. |
| NONGOAL-003 | Full-text and vector search | These are crowded markets and do not validate the source-aware attribute-cache thesis. | Redis Search already provides full-text, vector, geospatial, and hybrid filters. |
| NONGOAL-004 | Arbitrary native plugins | Unrestricted native code can crash or compromise the server. | Redis modules and Hazelcast member-side Java extensions are powerful but increase operational and security risk. The proposed product uses Wasm for tenant logic. |
| NONGOAL-005 | GPU dependency | GPUs increase deployment cost and are poorly matched to small selective cache queries. | Popular cache servers remain CPU-centric. Redis documents CPU-core scaling for vector operations rather than requiring GPUs. |

## 4. Recommended Rust technology stack

### 4.1 Stack decision

| Layer | Recommended technology | Requirement and rationale | Alternatives and competitor approach |
|---|---|---|---|
| Language | Stable Rust | Memory safety without garbage-collector pauses, predictable resource use, strong concurrency model, and native performance. | Redis is primarily C; Dragonfly is C++; Garnet is C#; Hazelcast and Ignite are Java. Rust aims to combine native efficiency with safer memory management. |
| Async runtime | Tokio | All network and connector I/O must use a mature asynchronous runtime. CPU-heavy query work must run in dedicated worker pools rather than block Tokio executor threads. | Redis uses its own event loop and worker facilities. Hazelcast and Ignite manage Java thread pools. Garnet uses .NET asynchronous and thread-scalable infrastructure. |
| gRPC | Tonic and Prost | Native API must use Protocol Buffers and HTTP/2 with streaming support. | Aerospike and Redis primarily use proprietary or RESP protocols. Ignite and Hazelcast use binary client protocols. gRPC provides standard code generation and streaming. |
| REST | Axum, Tower, Hyper | REST admin and convenience APIs must share middleware for authentication, limits, tracing, and timeouts. | Redis exposes RESP for data and REST primarily for management in commercial products. Couchbase and Elasticsearch expose broad HTTP APIs. |
| SQL engine | Apache DataFusion and Apache Arrow | SQL must compile into DataFusion logical plans, with a custom `TableProvider`, filter pushdown, projection pushdown, and custom physical operators that use native indexes. | Ignite uses Apache Calcite. Hazelcast has its own distributed SQL service. Couchbase implements SQL++. DataFusion avoids writing a parser, optimizer, and vectorized execution engine from scratch. |
| SQL parsing | DataFusion parser initially | SQL syntax must remain aligned with the execution engine. A separate parser is unnecessary until a custom dialect is required. | Ignite and Hazelcast expose their selected SQL dialects rather than accepting arbitrary vendor SQL. |
| mmap | `memmap2` behind an internal safe abstraction | Read-only immutable segment files must be mapped and accessed as byte slices. All unsafe mapping and lifetime handling must be isolated in one crate/module. | Aerospike uses memory, shared memory, PMem, and flash layouts. Garnet uses a hybrid log and storage tier. The proposed implementation uses the OS page cache through immutable mappings. |
| Equality/set indexes | Roaring bitmaps | Equality index postings should use compressed bitmaps when document IDs are dense enough. | Redis Search uses inverted-index iterators. Aerospike maintains node-local secondary indexes. Bitmap intersection enables fast `AND`, `OR`, and `NOT`. |
| String dictionary | FST or sorted dictionary segments | Immutable string values should map to compact term IDs without heap-heavy per-entry objects. | Search systems commonly use term dictionaries and postings. Hazelcast and Redis hide their internal dictionary implementations from clients. |
| Range indexes | Sorted immutable `(value, document_id)` segments plus a mutable ordered delta | Numeric and timestamp range scans must avoid keeping a large tree of heap objects in RAM. | Redis supports numeric filters; Aerospike numeric secondary indexes support ranges; Ignite uses sorted indexes. |
| Serialization | Protobuf for wire, a versioned zero-copy-friendly binary segment format on disk | Wire and persistent representations must be independently versioned. JSON must remain an ingestion and response format, not the primary internal layout. | Redis hashes and JSON use engine-specific representations. Aerospike uses its own record layout. Arrow provides a columnar interchange format for SQL batches. |
| Custom logic | Built-in typed expression AST plus Wasmtime | Common predicates should use a non-Turing-complete expression engine. Advanced code should use sandboxed Wasm with fuel, epoch interruption, memory limits, and no default WASI capabilities. | Aerospike expressions are strictly typed and non-Turing-complete. Redis uses sandboxed Lua. Couchbase provides SQL++ and JavaScript UDFs. |
| Metrics and traces | OpenTelemetry plus Prometheus exporter | Every request, query stage, hydration action, storage page fault proxy metric, and Wasm execution must be observable. | Redis, Hazelcast, Ignite, Aerospike, and Garnet all expose operational metrics, though formats vary. |
| Logging | `tracing` with structured JSON output | Logs must carry request ID, collection, shard, topology epoch, query fingerprint, and error classification. | Mature cache servers provide structured or parseable server logs and diagnostic tooling. |
| Configuration | Layered TOML/YAML plus environment variables and admin API | Static bootstrap/storage settings must be separated from dynamic collection configuration. | Redis uses configuration files and commands. Aerospike uses configuration plus info/admin commands. Hazelcast uses YAML/XML and APIs. |
| Testing | Cargo tests, property testing, fuzzing, deterministic simulation tests | Index correctness and recovery must be verified against a full-scan reference model. | Distributed databases maintain extensive correctness and failure testing; public reproducibility will be a project differentiator. |
| Packaging | OCI image, Docker Compose, Helm | A developer must reach the first successful query in under five minutes. | Redis, Valkey, Hazelcast, Ignite, and Couchbase all provide container or Kubernetes deployment paths. |

DataFusion is specifically designed as an extensible Rust query engine using Arrow and supports custom table providers, physical plans, and UDFs. See [DataFusion introduction](https://datafusion.apache.org/user-guide/introduction.html) and [custom table providers](https://datafusion.apache.org/library-user-guide/custom-table-providers.html).

### 4.2 Workspace structure

The recommended repository layout is:

```text
srotara/
  crates/
    srotara-server/             # Process startup and lifecycle
    srotara-api/                # Protobuf, REST models and error model
    srotara-catalog/            # Collections, schemas and index definitions
    srotara-storage/            # WAL, memtable, mmap segments and compaction
    srotara-index/              # Equality, range and composite index operators
    srotara-query/              # Native AST, planner and execution
    srotara-sql/                # DataFusion integration
    srotara-functions/          # Expression VM and Wasmtime host
    srotara-hydration/          # Connector framework and refresh policies
    srotara-cluster/            # Topology, membership, sharding and replication
    srotara-client/             # Rust smart client and bootstrap discovery
    srotara-observability/      # Metrics, tracing and diagnostics
    srotara-bench/              # Benchmark generators and comparison harness
  connectors/
    http/
    postgres/
  proto/
  deploy/
    docker/
    helm/
  docs/
  examples/
```

The POC may implement several logical crates in fewer physical crates initially, but public boundaries should follow this layout.

## 5. Data model and collection requirements

| ID | Priority | Requirement | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|
| DATA-001 | P0 | The server must organize data into named collections. | Collection names are unique within a namespace and are returned by catalog APIs. | Redis commonly uses key prefixes and index prefixes. Aerospike uses namespaces and sets. Couchbase uses buckets, scopes, and collections. |
| DATA-002 | P0 | Every collection must define a primary key and versioned schema. | Incompatible schema changes are rejected; additive compatible changes create a new schema version. | Redis JSON is schema-flexible and index schemas are separate. Ignite tables have explicit schemas. Aerospike is flex-schema and indexes declare expected types. |
| DATA-003 | P0 | Supported field types must include UTF-8 string, signed integer, floating point, decimal, boolean, timestamp, bytes, and arrays of scalar types. | Round-trip tests cover nullability, boundaries, invalid input, and schema evolution. | Redis Search uses tag, text, numeric, geo, vector, hash, and JSON fields. Aerospike secondary indexes support selected scalar and collection values. Ignite exposes SQL types. |
| DATA-004 | P0 | Each document must contain server metadata: version, creation time, update time, expiration time, source version, and freshness state. | Metadata is queryable through reserved fields and returned when requested. | Aerospike exposes record generation, TTL, and last-update metadata to expressions. Redis stores TTL separately and exposes it through commands. |
| DATA-005 | P0 | Put, update, delete, expiration, and index maintenance must be atomic on one shard. | A randomized reference-model test never observes an indexed result inconsistent with the visible record version. | Redis command execution and Lua provide atomicity on a shard. Aerospike performs record and secondary-index changes under record synchronization. Hazelcast entry processors are atomic per entry. |
| DATA-006 | P0 | The server must support collection and document TTL. | Expired documents are never returned by key or query after the expiration visibility boundary. | Redis provides key expiration. Hazelcast maps support TTL and max-idle. Aerospike records carry TTL. |
| DATA-007 | P1 | Collections must support configurable eviction policies and an explicit no-eviction mode. | Eviction metrics identify reason, collection, and bytes released; no-eviction returns a stable resource-exhausted error. | Redis provides multiple eviction policies and no-eviction. Hazelcast and Aerospike expose capacity and eviction policies. |

## 6. Index requirements

| ID | Priority | Requirement | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|
| IDX-001 | P0 | Equality indexes must support strings, booleans, integers, and timestamps. | Exact-match queries avoid full scans and expose index usage through `EXPLAIN`. | Redis tag/numeric indexes, Hazelcast hash/sorted indexes, Aerospike secondary indexes, and Ignite hash/sorted indexes address this. |
| IDX-002 | P0 | Numeric and timestamp range indexes must support inclusive and exclusive bounds. | Boundary tests cover min/max values, nulls, deleted values, and concurrent updates. | Redis numeric filters and Aerospike integer range queries provide comparable functionality. Ignite and Couchbase use ordered indexes. |
| IDX-003 | P0 | Array fields must support membership indexing. | A document appears once even if an array contains duplicate indexed values. | Redis tag/JSON indexing and Aerospike list/map secondary indexes support multi-value fields. |
| IDX-004 | P0 | Boolean query operations must support `AND`, `OR`, and `NOT`. | Results match a full-scan reference implementation and short-circuit using cardinality estimates. | Redis compiles queries into intersection, union, and negation iterators. Hazelcast predicates and SQL provide boolean composition. |
| IDX-005 | P0 | Indexes must expose cardinality, distinct-value estimate, bytes, update rate, and last-build status. | Metrics and admin APIs report these values for each index. | Redis and Aerospike expose index statistics; Ignite system views expose catalog metadata. |
| IDX-006 | P1 | Composite indexes must support declared field order. | Planner uses a composite index only when the applicable prefix can constrain the query. | Couchbase and relational engines emphasize leading-column order. Redis supports composite query behavior through multiple indexes and query planning. |
| IDX-007 | P1 | Computed indexes must index a deterministic expression result or create a sparse index. | A computed index is rebuilt deterministically from stored documents and rejects volatile functions. | Aerospike expression indexes can index computed values and create sparse indexes. Hazelcast supports custom attribute extractors that can be indexed. |
| IDX-008 | P1 | Online index creation must not block normal reads and writes for the duration of the build. | Writes occurring during a build are included before the index becomes readable. | Aerospike builds indexes in the background on each node and applies concurrent writes. Redis creates and maintains indexes incrementally. |
| IDX-009 | P1 | Index versions must be independently checksummed and rebuildable. | Corruption injection causes the index to be quarantined and rebuilt without treating index files as the source of truth. | Mature systems rebuild secondary indexes from authoritative records; Aerospike stores index definitions in cluster metadata. |
| IDX-010 | P2 | The planner should combine multiple independent indexes when cheaper than using one index plus residual filtering. | Cost tests show selection based on estimated candidate counts. | Redis Query Engine combines index iterators. Ignite 3 documents multi-index queries. Aerospike generally selects one secondary index and applies filter expressions afterward. |

## 7. Custom search logic requirements

### 7.1 Execution model

Custom logic must execute in explicit stages:

```text
Parse and validate
  -> identify indexable predicates
  -> select and intersect/union index candidates
  -> load required fields only
  -> evaluate residual built-in expression
  -> evaluate optional Wasm predicate or scorer
  -> sort/project/limit
  -> return results and execution statistics
```

Arbitrary user logic must not replace the index planner. It operates on a bounded candidate set unless an administrator explicitly permits a scan.

### 7.2 Requirements

| ID | Priority | Requirement | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|
| FUNC-001 | P0 | Provide a typed, non-Turing-complete expression language for common custom predicates. | Expressions support arithmetic, comparisons, boolean logic, conditional expressions, string functions, timestamp functions, null handling, and field access without loops, recursion, network, or filesystem access. | Aerospike expressions are strictly typed and intentionally non-Turing-complete for predictable execution. Redis Search provides a query and aggregation expression language. Hazelcast provides predicates and SQL expressions. |
| FUNC-002 | P0 | The planner must separate indexable and residual expression components. | `category = 'book' AND custom(price, discount)` uses the category index before invoking custom logic. | Aerospike applies an index filter and then record filter expressions. Redis creates an iterator tree and loads records only when necessary. |
| FUNC-003 | P1 | Users must be able to register Wasm scalar predicates, scoring functions, and projections. | A signed Wasm artifact can be registered by name and version and referenced by native query and SQL. | Redis provides server-side Lua scripts and persistent Redis Functions. Couchbase supports query UDFs. Hazelcast sends predicates or entry processors to members. |
| FUNC-004 | P1 | Wasm functions must run in a deny-by-default sandbox. | No filesystem, network, clock, random, environment, process, or host-memory access exists unless a future capability is explicitly granted. | Redis calls its Lua engine sandboxed. WebAssembly executes modules in an isolated sandbox and host access is controlled through imports. |
| FUNC-005 | P1 | Every Wasm invocation must have fuel, wall-clock, memory, result-size, and candidate-count limits. | Infinite-loop and memory-growth tests terminate with a stable `FUNCTION_RESOURCE_LIMIT` error without affecting other requests. | Redis scripts can block the server and therefore require time limits and operational care. Wasmtime provides fuel, epoch interruption, and resource limiters, permitting stricter isolation. |
| FUNC-006 | P1 | Functions used in computed indexes must be deterministic, immutable, and version-pinned. | Changing function code creates a new function version and requires an index rebuild before use. | Aerospike computed expression indexes use deterministic expressions. Database UDF systems generally distinguish immutable and volatile functions for planning. |
| FUNC-007 | P1 | Function compilation must be cached and isolated from request threads. | First registration compiles the module; query invocations use a precompiled artifact and bounded instance pool. | Redis Functions compile/evaluate libraries when loaded and persist function artifacts with the database. |
| FUNC-008 | P1 | Function execution must be observable. | Metrics include invocations, candidate rows, CPU/fuel, duration, traps, timeouts, and rejected registrations by tenant/function/version. | Redis exposes slow-script operational behavior; DataFusion and database engines expose query plans but custom function telemetry varies. Detailed per-function metrics can differentiate this product. |
| FUNC-009 | P2 | SQL scalar UDFs must be able to call the same built-in or Wasm functions used by the native API. | `WHERE my_predicate(field1, field2)` produces the same function version and semantics as native queries. | DataFusion supports scalar, aggregate, window, table, and asynchronous UDF extension points. Couchbase exposes UDFs directly in SQL++. |
| FUNC-010 | P2 | Administrators must be able to disable user code per tenant or collection. | Requests referencing functions fail before execution when the policy disables them. | Enterprise databases and cache platforms commonly control scripting or extensions through permissions and configuration. |

Wasmtime is recommended because WebAssembly modules are sandboxed and Wasmtime exposes fuel, epoch interruption, and resource limiting. See [WebAssembly security](https://webassembly.org/docs/security/) and [Wasmtime Rust API](https://docs.wasmtime.dev/api/wasmtime/).

### 7.3 Function interface

The initial Wasm interface should remain deliberately small:

```text
predicate(document_fields, query_arguments) -> bool
score(document_fields, query_arguments) -> float64
project(document_fields, query_arguments) -> byte_buffer
```

Requirements:

- Inputs must include only declared fields.
- Values must use a stable versioned ABI.
- No host callback may issue another cache query.
- POC execution should be row-oriented for simplicity.
- A later version may add Arrow batch-oriented functions for vectorized execution.
- Traps must fail the query by default; an explicit policy may treat a predicate trap as `false`.
- Function result caching may be enabled only for immutable functions with bounded arguments.

## 8. Native query engine requirements

| ID | Priority | Requirement | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|
| QRY-001 | P0 | Provide a structured query AST independent of REST, gRPC, and SQL syntax. | The same AST can be created from Protobuf, JSON, or SQL logical plans. | Redis compiles query syntax into an internal iterator tree. DataFusion separates SQL parsing, logical planning, physical planning, and execution. |
| QRY-002 | P0 | Support filter, projection, sort, limit, and cursor. | Requests have deterministic ordering when pagination is used. | Redis Search and Couchbase support filtering, projection, sorting, and pagination. Aerospike supports query pagination through partition filters. |
| QRY-003 | P0 | Expose `EXPLAIN` and `EXPLAIN ANALYZE`. | Output identifies chosen indexes, estimated candidates, actual candidates, loaded documents, residual predicates, function cost, and timing by stage. | Redis provides `FT.EXPLAIN`; SQL systems such as Ignite and Couchbase expose query planning tools. |
| QRY-004 | P0 | Reject accidental full scans by default. | A query requiring a scan returns `SCAN_NOT_ALLOWED` unless the request and policy explicitly permit it. | Redis documentation cautions about complex indexing patterns; Aerospike distinguishes primary-index scans from secondary-index queries. Guardrails will improve predictable cache behavior. |
| QRY-005 | P0 | Enforce result, byte, time, and candidate limits. | Tests demonstrate cancellation during candidate generation, residual filtering, function execution, and streaming. | Production cache/query systems provide command timeouts, result controls, or administrative limits, though behavior differs. |
| QRY-006 | P1 | Maintain lightweight statistics for cost-based index selection. | Planner prefers the most selective applicable index and refreshes estimates without full blocking scans. | Aerospike recommends selecting the index with the lowest entries per value. Couchbase uses selectivity in its optimizer. Redis uses query-planning heuristics. |
| QRY-007 | P1 | Stream large result sets with backpressure. | Slow clients do not cause unbounded server buffering. | gRPC streaming, Aerospike query streaming, and DataFusion record-batch streams provide comparable execution patterns. |
| QRY-008 | P1 | Support stable query fingerprints. | Metrics aggregate structurally equivalent queries without recording sensitive literal values. | SQL databases normalize queries for statistics; cache products commonly expose command-level rather than detailed normalized query metrics. |

## 9. SQL engine wrapper requirements

### 9.1 SQL architecture

Apache DataFusion should provide parsing, type coercion, logical optimization, vectorized execution, and standard functions. A custom `TableProvider` and physical operators must translate filter and projection pushdown into native index operations.

The SQL layer must not read mmap files independently. It must use the same catalog, snapshot, authorization, query planner, and record decoder as the native API.

### 9.2 SQL requirements

| ID | Priority | Requirement | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|
| SQL-001 | P0 | Support read-only `SELECT` for one collection. | `SELECT fields FROM collection WHERE predicate ORDER BY field LIMIT n` returns results equivalent to the native API. | Ignite provides standards-oriented distributed SQL. Hazelcast provides SQL over maps and streams. Couchbase provides SQL++ over JSON. Redis Search uses a proprietary query syntax rather than general SQL. |
| SQL-002 | P0 | Push eligible `WHERE` predicates into native indexes. | `EXPLAIN` shows index pushdown rather than an Arrow full scan for supported predicates. | DataFusion custom `TableProvider` implementations advertise filter pushdown. Ignite and Couchbase optimizers choose indexes automatically. |
| SQL-003 | P0 | Push projections and limits where semantics permit. | Only requested fields are decoded, and limit is applied before unnecessary document loading when ordering permits. | Redis Query Engine avoids document loading when only IDs are required. Columnar SQL engines use projection and limit pushdown. |
| SQL-004 | P0 | Support parameters rather than requiring literal interpolation. | gRPC and REST SQL endpoints accept positional or named typed parameters and reject multi-statement injection. | Established SQL drivers provide parameter binding. This is essential for safe application use. |
| SQL-005 | P0 | Support `EXPLAIN` and `EXPLAIN ANALYZE`. | SQL output includes both DataFusion nodes and native index operators. | Ignite, Couchbase, and relational databases expose plan inspection. Redis Search provides a separate explain command. |
| SQL-006 | P1 | Support built-in scalar functions and registered safe UDFs. | Function typing and behavior are identical between SQL and native queries. | DataFusion supports scalar, aggregate, window, table, and async UDFs. Couchbase exposes SQL++ UDFs. |
| SQL-007 | P1 | Support controlled aggregations such as `COUNT`, `MIN`, `MAX`, and grouped counts. | Aggregations enforce scan and memory budgets and use index metadata when valid. | Redis Search supports aggregations. Hazelcast and Ignite provide SQL aggregation. |
| SQL-008 | P1 | Expose catalog views for collections, fields, indexes, functions, shards, and freshness. | Users can query read-only `system.*` tables. | Ignite exposes cluster-wide system views. Other databases expose catalogs or admin APIs. |
| SQL-009 | P2 | Support DML mapping for `INSERT`, `UPDATE`, and `DELETE` within one collection. | DML uses the same atomic document/index path as native mutations and clearly defines affected-row limits. | Ignite and Couchbase support SQL DML. Redis typically uses commands or scripts rather than SQL DML. |
| SQL-010 | P3 | Consider restricted colocated joins only after the single-collection product is proven. | Any join design must define distribution, memory, timeout, and spill semantics before release. | Ignite and Couchbase support joins, but joins significantly expand scope and can violate predictable cache latency. |

### 9.3 Initial SQL dialect

Supported in the POC:

```sql
SELECT <projection>
FROM <collection>
WHERE <boolean expression>
[ORDER BY <indexed-or-projected-field> ASC|DESC]
[LIMIT <positive integer>]
```

Supported predicates:

- `=`, `!=`, `<`, `<=`, `>`, `>=`
- `BETWEEN`
- `IN`
- `IS NULL`, `IS NOT NULL`
- `AND`, `OR`, `NOT`
- Registered immutable scalar functions

Not supported in the POC:

- Joins
- Subqueries
- Window functions
- Arbitrary scans without an explicit option
- Multi-statement transactions
- DDL through SQL
- Network-performing asynchronous UDFs

## 10. Memory-mapped and larger-than-memory storage requirements

### 10.1 Storage design

`mmap` does not eliminate RAM use. It allows the operating system to page mapped file regions into and out of the page cache. Hot pages still occupy RAM, and random access can create page faults and unpredictable tail latency. The product must therefore expose a controlled memory budget and measure page-fault-sensitive behavior.

Recommended design:

```text
Write request
  -> append and fsync according to WAL durability policy
  -> update mutable in-memory memtable and delta indexes
  -> seal memtable at threshold
  -> write immutable data and index segment files
  -> checksum and atomically publish manifest
  -> mmap segment read-only
  -> compact segments in background
  -> atomically replace manifest
  -> unmap and delete old segments only after readers release snapshots
```

### 10.2 mmap requirements

| ID | Priority | Requirement | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|
| MMAP-001 | P0 | Immutable data segments must be memory mapped read-only. | A data set larger than the configured application heap is queried successfully while mapped bytes and resident bytes are reported separately. | Garnet provides larger-than-memory tiering with a configurable memory log and disk storage. Aerospike commonly stores data on SSD and keeps only selected metadata/indexes in memory or flash. |
| MMAP-002 | P0 | Immutable equality and range index segments must also support mmap access. | Index lookup does not deserialize an entire index into heap memory at startup. | Aerospike can store primary and secondary indexes on memory or flash in commercial editions. Many search engines map immutable index files. |
| MMAP-003 | P0 | All unsafe mmap operations must be isolated behind a reviewed storage abstraction. | No other crate receives raw mutable pointers or can truncate/modify a mapped file. | `memmap2` exposes mappings as byte slices but mapping safety depends on file lifetime and mutation discipline. Mature engines isolate storage-specific unsafe code. |
| MMAP-004 | P0 | Mapped files must be immutable for the lifetime of a mapping. | Compaction writes new files and atomically swaps manifests; it never edits a mapped segment in place. | Log-structured and segment-based engines generally use copy-on-write or immutable files to simplify concurrency and crash recovery. Aerospike also writes new record versions copy-on-write. |
| MMAP-005 | P0 | Segment files must contain version, schema ID, collection ID, creation epoch, checksums, offsets, and length bounds. | Corruption and truncated-file tests fail safely without out-of-bounds reads or undefined behavior. | Production databases version and checksum persistent formats. The exact format is product-specific. |
| MMAP-006 | P0 | The server must maintain a bounded in-memory mutable layer. | A configured memory threshold seals the memtable and provides backpressure if flush cannot keep up. | Garnet configures memory log size. LSM-based systems use memtables before immutable files. Redis is primarily memory resident and handles persistence separately. |
| MMAP-007 | P0 | Startup must load manifests and map valid segments without copying all records into RAM. | Restart time is proportional primarily to file mapping and WAL recovery, not total record decoding. | Aerospike shared-memory or flash index configurations support fast restart. Garnet uses checkpoint recovery and storage tiers. |
| MMAP-008 | P1 | Background compaction must reclaim overwritten, deleted, and expired records. | Compaction respects an I/O budget and does not cause benchmark p99 to exceed the declared maintenance SLO. | Garnet documents automatic log compaction. Aerospike continuously defragments storage. LSM systems compact immutable segments. |
| MMAP-009 | P1 | The engine must expose configurable page warming and access hints. | Operators can prewarm selected index metadata or collection ranges and observe warmup progress. | Aerospike recommends local NVMe and capacity planning. OS-backed mmap engines commonly use prefetch and access hints; implementation details are usually internal. |
| MMAP-010 | P1 | The server must distinguish heap, mapped virtual bytes, resident set, page cache estimates, WAL, and index bytes. | Metrics and diagnostics prevent users from mistaking virtual mapped size for physical RAM use. | Garnet documents separate index, log, object, and read-cache memory. Aerospike provides explicit capacity formulas for data and indexes. |
| MMAP-011 | P1 | Storage must support memory-only, mmap-local-disk, and hybrid modes per collection. | The same query semantics pass in all storage modes. | Aerospike supports in-memory, hybrid memory, and all-flash configurations. Garnet supports memory and tiered storage. |
| MMAP-012 | P2 | Recovery must tolerate a crash during flush, manifest swap, and compaction. | Fault-injection tests recover to the last committed WAL position without publishing partial segments. | Mature persistent caches use WAL/AOF plus checkpoints or durable metadata. Redis uses AOF/RDB; Garnet uses AOF and checkpoints. |

The Rust `memmap2` crate provides cross-platform file-backed read-only and mutable mappings. The product should use read-only mappings for published segments and avoid externally mutable mapped files. See [`memmap2`](https://docs.rs/memmap2/latest/memmap2/).

### 10.3 Memory budgets

The server must support explicit budgets for:

- Mutable records
- Mutable indexes
- Compaction buffers
- Query working memory
- SQL Arrow batches
- Wasm instances
- Hydration responses
- Connection buffers
- Metadata and statistics

Cross-budget borrowing must be bounded. Memory exhaustion must cause admission control or a stable resource error, not uncontrolled process termination.

## 11. GPU acceleration requirements and decision

### 11.1 Decision

GPU acceleration is **not a POC requirement** and must not be part of the core deployment dependency.

GPUs are poorly matched to:

- Single-key hash lookups
- Small selective index intersections
- Short request/response operations
- Pointer-heavy tree navigation
- Small Wasm predicates
- Workloads where data begins in CPU page cache or mmap files

The cost of copying data to a GPU, scheduling kernels, and synchronizing results is likely to exceed the computation saved.

GPUs may help later with:

- Large batch scans
- Very large bitmap operations
- Vector similarity search
- Columnar filters and aggregations over millions of candidates
- Compression/decompression experiments
- Offline index construction

### 11.2 GPU requirements

| ID | Priority | Requirement | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|
| GPU-001 | P0 | The core product must run efficiently without a GPU. | All POC acceptance tests run on commodity CPU instances. | Redis, Hazelcast, Ignite, Aerospike, and Garnet are fundamentally CPU-based systems. Redis documents CPU multithreading for vector operations. |
| GPU-002 | P2 | Query execution should expose an internal accelerator interface without coupling storage to CUDA. | CPU implementations remain authoritative and an accelerator can accept an Arrow batch and return equivalent results. | Popular caches generally scale with CPU cores or shards. RAPIDS cuDF demonstrates GPU filtering and aggregation over Arrow-like columnar data, but it is an analytical rather than cache-serving model. |
| GPU-003 | P3 | GPU execution may be enabled only for sufficiently large batches. | A cost model considers candidate count, bytes to transfer, resident GPU data, queue delay, and expected speedup. | Redis chooses among algorithms for filtered vector queries based on selectivity; the proposed engine should similarly select CPU or accelerator based on cost. |
| GPU-004 | P3 | GPU results must be bitwise or semantically equivalent to CPU results within documented numeric tolerance. | Differential tests run CPU and GPU implementations against identical inputs. | Accelerator-enabled analytical systems provide CPU fallback and correctness validation. |
| GPU-005 | P3 | GPU failure must degrade to CPU or fail only the affected query. | Device reset and out-of-memory tests do not crash the cache server. | Most caches avoid this operational dependency entirely; safe fallback is mandatory if introduced. |
| GPU-006 | P3 | GPU support requires a commercial TCO gate. | It must demonstrate at least 3x end-to-end speedup and at least 20% better workload TCO after transfer, queueing, and idle GPU cost. | This is stricter than a kernel-only benchmark and prevents an impressive but financially harmful feature. |

RAPIDS cuDF shows that GPUs can accelerate large filtering, joining, and aggregation workloads. That supports a future Arrow-batch accelerator, not a GPU-first cache architecture. See [cuDF documentation](https://docs.rapids.ai/api/cudf/latest/index.html).

## 12. API and bootstrap-server requirements

### 12.1 API surfaces

The product must expose:

- Native gRPC data API
- REST convenience API
- REST or gRPC administration API
- SQL query endpoint
- Health and readiness endpoints
- Metrics endpoint
- Smart-client bootstrap and topology API

### 12.2 Bootstrap behavior

A user configures two or more bootstrap addresses:

```text
srotara-1.example.com:7443,srotara-2.example.com:7443,srotara-3.example.com:7443
```

The client

1. Attempts bootstrap addresses using bounded parallel connection attempts.
2. Performs TLS and authentication.
3. Validates the expected cluster ID or name.
4. Requests the topology snapshot.
5. Opens a topology watch stream.
6. Routes key operations directly to the shard primary or permitted replica.
7. Routes multi-shard queries to a coordinator selected from the topology.
8. Refreshes topology on epoch mismatch, redirect, stream termination, or timer.
9. Retains bootstrap addresses even if they are not current shard owners.

### 12.3 Bootstrap requirements

| ID | Priority | Requirement | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|
| API-001 | P0 | Provide a simple single-node endpoint for key, query, schema, SQL, and hydration operations. | `curl` and a generated gRPC client can complete the full POC demo. | Redis offers a compact command protocol. Couchbase offers SDK and REST interfaces. Hazelcast and Aerospike rely heavily on SDKs. |
| API-002 | P0 | Publish versioned Protobuf and OpenAPI definitions. | CI detects incompatible API changes and generated clients compile. | gRPC standardizes generated clients; cache-specific protocols such as RESP require independently maintained client implementations. |
| API-003 | P0 | Use a stable structured error model. | Errors include code, retryability, request ID, topology epoch, and safe detail. | Redis uses error prefixes such as `MOVED`; gRPC uses status codes and metadata; Aerospike clients expose stable result codes. |
| API-004 | P1 | Accept multiple bootstrap server addresses. | The client starts when any configured address is reachable and rejects the wrong cluster identity. | Aerospike clients accept seed hosts and discover the rest of the cluster. Hazelcast clients accept cluster members or discovery services. |
| API-005 | P1 | Return topology containing cluster ID, epoch, shard ranges, node IDs, roles, endpoints, zones, health, capabilities, and replica lag. | A client can build a complete routing table from one response. | Redis `CLUSTER SHARDS` returns slot ranges, nodes, roles, endpoints, offsets, and health. Aerospike clients maintain node and partition maps discovered from seeds. |
| API-006 | P1 | Provide a streaming topology watch. | Clients receive ordered epoch updates and recover by requesting a full snapshot after gaps. | Aerospike client tend loops periodically refresh topology. Redis clients usually refresh after redirects or polling. A watch stream reduces convergence delay. |
| API-007 | P1 | Return redirect information when a request reaches the wrong node. | The error contains current epoch and destination endpoint; clients update only after validating cluster identity and TLS. | Redis Cluster uses `MOVED` and `ASK` redirections. |
| API-008 | P1 | Provide both smart-routing and gateway modes. | Smart clients use direct shard routing; simple clients can send requests to a gateway/coordinator with an explicit latency tradeoff. | Redis Enterprise can expose a single endpoint through proxies while OSS Cluster clients route using topology. Aerospike primarily uses smart clients for one-hop routing. |
| API-009 | P1 | Bootstrap and topology endpoints must require authentication in secured deployments. | Unauthorized clients cannot enumerate internal addresses or cluster metadata. | Enterprise cache products protect management and data-plane discovery using TLS and credentials. |
| API-010 | P1 | Support DNS names, Kubernetes services, IPv4, and IPv6 advertised endpoints. | Topology tests cover NAT, separate internal/external endpoints, and TLS server names. | Redis `CLUSTER SHARDS` distinguishes endpoint fields and TLS ports. Aerospike cloud guidance emphasizes hostname and TLS-name configuration. |
| API-011 | P1 | Clients must cache topology and apply exponential backoff with jitter. | Loss of bootstrap nodes does not interrupt existing routed traffic while known shard nodes remain reachable. | Aerospike clients are long-lived, pool connections, and periodically tend cluster status. Redis cluster clients cache slot maps. |
| API-012 | P2 | Provide official Rust, Java, Go, Python, Node.js, and .NET clients. | Each client passes shared protocol and topology conformance tests. | Redis, Hazelcast, Aerospike, Ignite, and Couchbase adoption is supported by multi-language SDK ecosystems. |

Reference approaches:

- [Redis `CLUSTER SHARDS`](https://redis.io/docs/latest/commands/cluster-shards/)
- [Redis Cluster specification](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/)
- [Aerospike seed-host connection and discovery](https://aerospike.com/docs/develop/client/go/connect/)

### 12.4 Initial API operations

Data API:

```text
PutDocument
GetDocument
DeleteDocument
BatchGetDocuments
QueryDocuments
StreamQueryDocuments
ExecuteSql
ExplainQuery
```

Catalog API:

```text
CreateCollection
GetCollection
ListCollections
AlterCollection
DropCollection
CreateIndex
GetIndex
ListIndexes
DropIndex
```

Function API:

```text
RegisterFunction
GetFunction
ListFunctions
DeleteFunctionVersion
ValidateFunction
```

Cluster API:

```text
GetClusterInfo
GetTopology
WatchTopology
GetNodeStatus
```

Hydration API:

```text
CreateSource
TestSource
HydrateKey
StartSnapshot
GetHydrationStatus
RefreshCollection
```

## 13. Hydration and source-integration requirements

| ID | Priority | Requirement | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|
| HYD-001 | P0 | Implement read-through hydration by primary key. | Concurrent misses for one key result in one source operation and consistent responses. | Ignite CacheStore and Geode CacheLoader load missing values. Application-managed Redis cache-aside usually requires custom code. |
| HYD-002 | P0 | Implement stale-while-revalidate. | A stale allowed record returns immediately with freshness status while exactly one background refresh runs. | CDNs commonly expose this behavior; database cache products often require application or connector logic. This should be a product differentiator. |
| HYD-003 | P0 | Support negative caching. | Missing-source responses can be cached separately with a shorter configurable TTL. | Redis users commonly implement negative-cache sentinels manually. Managed behavior reduces source amplification. |
| HYD-004 | P0 | Implement HTTP and PostgreSQL connectors. | Both connectors support authentication, timeouts, retries, mapping, and health tests. | Redis Data Integration supports major databases through CDC. Ignite and Geode expose application-defined store/loader interfaces. |
| HYD-005 | P0 | Return source and freshness metadata. | Results identify cache state, age, last successful refresh, source version when available, and stale reason. | Existing caches expose TTL but generally do not standardize source freshness per result. |
| HYD-006 | P1 | Support initial bulk snapshot. | Snapshot progress, resume point, rate, failures, and estimated completion are observable. | Redis Data Integration performs initial snapshot then streaming CDC. |
| HYD-007 | P1 | Support CDC updates for PostgreSQL. | Updates are idempotent and source LSN progress is persisted. | Redis Data Integration uses CDC through Debezium and maintains source synchronization. |
| HYD-008 | P1 | Enforce per-source rate, concurrency, and circuit-breaker policies. | A failing source cannot exhaust server threads or connection pools. | Application cache-aside implementations typically add libraries for this. Built-in protection is a differentiator. |
| HYD-009 | P1 | Support declarative field mapping and transformations. | A mapping can rename, cast, omit, and compute fields using safe expressions. | Redis Data Integration supports configuration-driven filtering and transformations. Hazelcast and Ignite use mapping/store code. |
| HYD-010 | P1 | Provide a dead-letter stream for unprocessable source records. | Operators can inspect, replay, or discard failures without blocking healthy records. | CDC platforms such as Debezium ecosystems use durable error handling; cache loaders often leave this to applications. |
| HYD-011 | P2 | Add generic gRPC, SQL Server, MySQL, Kafka/Debezium, and MongoDB connectors. | Connectors pass a shared conformance suite. | Redis RDI and enterprise integration platforms compete through broad connector coverage. |

## 14. Persistence, durability, and recovery requirements

| ID | Priority | Requirement | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|
| DUR-001 | P0 | Provide configurable WAL modes: none, asynchronous, and acknowledged durable. | Documentation states exact data-loss boundaries for each mode. | Redis provides RDB and AOF policies. Garnet provides AOF and checkpoints. Aerospike supports in-memory and persisted configurations. |
| DUR-002 | P0 | Recover mutable state from WAL after loading mmap segments. | Crash tests recover acknowledged writes and discard incomplete records. | Redis replays AOF; Garnet combines AOF and checkpoints; durable databases use WAL recovery. |
| DUR-003 | P0 | Persist an atomic manifest of active segments and catalog versions. | Partial manifest writes cannot become current after restart. | Storage engines use atomic metadata or checkpoint publication to identify valid files. |
| DUR-004 | P1 | Support online checkpoints and export. | A checkpoint represents a consistent collection snapshot without stopping normal reads. | Redis supports snapshots; Garnet documents non-blocking checkpoint and recovery. |
| DUR-005 | P1 | Verify data and index checksums during recovery and background scrubbing. | Corrupt indexes rebuild; corrupt source-of-truth segments produce a clear degraded state and recovery instructions. | Mature engines checksum files and distinguish rebuildable index corruption from data corruption. |
| DUR-006 | P2 | Support S3 and Azure Blob backup targets. | Backup, restore, encryption, retention, and cross-account access tests pass. | Managed cache and database products integrate with cloud object storage for backup and restore. |

## 15. Cluster, replication, and CAP requirements

| ID | Priority | Requirement | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|
| CLU-001 | P1 | Partition collections using stable virtual shards and rendezvous or equivalent hashing. | Node changes move a bounded subset of virtual shards and preserve document ownership deterministically. | Redis Cluster maps hash slots to shards. Aerospike maps partitions to nodes. Hazelcast partitions maps across members. |
| CLU-002 | P1 | Support replication factors one, two, and three. | Placement never puts two copies of one shard on the same node and prefers separate zones. | Aerospike and Hazelcast expose replica/backup counts. Redis uses primary-replica shards. |
| CLU-003 | P1 | Replicate WAL mutations and rebuild indexes deterministically on replicas. | Replica data and index checksums converge with the primary at a declared log position. | Redis replicates command/data effects. Aerospike maintains indexes on each node. Redis active-active replicates data while local search indexes are maintained per instance. |
| CLU-004 | P1 | Use a CP metadata plane for membership, collection schemas, function versions, index definitions, and shard ownership. | Metadata changes require quorum and carry monotonically increasing epochs. | Hazelcast separates AP data structures from a CP subsystem. Many distributed systems use consensus for control metadata. |
| CLU-005 | P1 | Default to primary writes and asynchronous replica application. | The documented default favors availability and low latency while exposing replication lag and possible failover loss. | Redis and Garnet use primary-replica asynchronous replication. Aerospike provides AP and strong-consistency modes. |
| CLU-006 | P1 | Define read policies: primary, nearest replica, and bounded-lag replica. | Clients can request a policy and receive an error rather than an out-of-policy result. | Aerospike clients support replica and rack-aware policies. Redis replicas can serve reads with eventual consistency. |
| CLU-007 | P1 | Automate failover with a fencing epoch. | A former primary cannot accept successful writes after a newer primary epoch is committed. | Distributed caches promote replicas; consensus/fencing prevents split-brain writes. Redis Cluster uses failure detection and promotion. |
| CLU-008 | P2 | Support online shard migration and rebalancing. | Reads and writes remain available with documented transient consistency behavior and no duplicate visible records in paginated queries. | Redis Cluster migrates slots and uses redirections. Aerospike automatically rebalances partitions. Garnet supports key migration. |
| CLU-009 | P2 | Consider per-collection quorum writes only after benchmark and partner validation. | Any CP mode must specify quorum, linearizability scope, index-query semantics, availability behavior, and latency. | Aerospike offers AP and strong-consistency namespaces but documents secondary-query caveats. Hazelcast CP is mainly intended for coordination primitives. |
| CLU-010 | P3 | Multi-region active-active requires an explicit conflict model. | No active-active claim is released without conflict rules for records, TTL, indexes, hydration, and custom functions. | Redis Enterprise uses CRDTs and strong eventual consistency. Aerospike XDR is asynchronous and exposes policy choices. |

## 16. Security, privacy, and multi-tenancy requirements

Security is a release property, not a feature that can be postponed until the enterprise edition. The source-available server must be safe to expose inside a production network with documented hardening. Commercial editions may add identity-provider integrations, compliance evidence, centralized policy, and managed response, but must not withhold fixes or baseline controls.

### 16.1 OWASP assurance scope

The security program shall use these baselines:

- OWASP Application Security Verification Standard (ASVS) 5.0.0 Level 2 for every production component.
- ASVS 5.0.0 Level 3 for the authentication and authorization boundary, administrative/control plane, key and secret handling, cluster membership, backup/restore, and untrusted Wasm execution.
- OWASP Top 10:2025 and OWASP API Security Top 10:2023 as risk-communication and negative-test checklists, not as substitutes for ASVS.
- Applicable OWASP cheat sheets for REST, gRPC, authentication, authorization, SQL and NoSQL injection, SSRF, deserialization, cryptographic storage, secrets, logging, Docker, Kubernetes, and software supply chain.
- OWASP Software Component Verification Standard (SCVS) for dependency and build-pipeline governance.

"OWASP compliant" must not be used as a blanket marketing claim. A release may claim conformance only to a named standard, version, level, component scope, and verification date, with an evidence matrix and identified exceptions. Mobile, browser UI, LLM, smart-contract, and IoT OWASP standards are currently not applicable because those components do not exist; their applicability must be reassessed if the product adds them.

Priority meanings in this section are stricter than elsewhere: P0 is required in the public POC where the feature exists; P1 is required before a production pilot; P2 is required before commercial general availability.

### 16.2 Assurance, threat modeling, and secure defaults

| ID | Priority | Requirement | OWASP coverage | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|---|
| SEC-001 | P0 | Maintain a versioned threat model for data, control, hydration, storage, function, and cluster planes. Include trust boundaries, assets, attacker goals, abuse cases, and mitigations. | Top 10 A06; ASVS architecture controls | The repository contains data-flow diagrams and a risk register covering anonymous clients, authenticated tenants, malicious administrators, compromised nodes, hostile source systems, and malicious Wasm. Every material design change updates or explicitly accepts the model. | Redis and other mature systems publish security models and protected deployment guidance; enterprise vendors add formal architecture reviews. This product must keep a project-specific model because its source hydration and user-code paths create additional boundaries. |
| SEC-002 | P0 | Provide separate `development` and `production` profiles; production must fail closed. | A02, A06, A10; API8 | Production rejects missing identity configuration, default credentials, plaintext listeners, wildcard connector destinations, unrestricted scans, unsigned administrative functions, and world-readable data directories. Insecure development mode emits a persistent warning and cannot bind to a non-loopback address without a second explicit override. | Redis uses protected mode and bind controls; databases ship security configuration guides. The proposed server adds an opinionated fail-closed production profile. |
| SEC-003 | P1 | Store a machine-readable security baseline and detect drift. | A02; API8; ASVS configuration controls | Startup validates file permissions, listeners, TLS, identity, secrets, Wasm capabilities, connector egress, backup encryption, and audit export. The administrative API reports deviations without exposing secrets. | Enterprise Redis, Couchbase, Aerospike, and Hazelcast products expose configuration and security state through management tools; cloud services enforce templates and policy. |
| SEC-004 | P1 | Trace every applicable ASVS 5.0.0 requirement to implementation, automated evidence, manual evidence, or a documented exception. | All applicable ASVS areas | CI publishes a versioned control matrix. Exceptions have an owner, risk, compensating control, expiration date, and approval. Level 3 subsystems are separately identified. | Mature commercial products map controls to certification evidence. Open-source caches generally provide features but not a public ASVS traceability matrix; publishing one is a trust differentiator. |
| SEC-005 | P2 | Commission independent penetration testing and architecture review before commercial GA and after material boundary changes. | A06; API security testing | Scope includes REST, gRPC, SQL, hydration, Wasm, cluster bootstrap, tenant isolation, mmap/WAL corruption, container images, and cloud manifests. Critical findings block release; sanitized results and remediation status are published. | Managed cache vendors use third-party assessments and compliance programs. Community projects often depend on researcher reports; this product should combine both. |

### 16.3 Identity, authentication, and session security

| ID | Priority | Requirement | OWASP coverage | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|---|
| SEC-006 | P0 | Require authenticated access in production and distinguish human, service, node, and emergency identities. | A07; API2 | Every non-health request resolves to an immutable principal ID, tenant, identity type, authentication method, and credential identifier. Liveness reveals no sensitive state; readiness may be network-restricted. Anonymous data access is rejected. | Redis uses ACL users; Aerospike and Couchbase use users and roles; Hazelcast supports configured authentication. Cloud offerings commonly distinguish service and administrative identities. |
| SEC-007 | P0 | Support TLS client certificates for service and node identity; add OIDC/OAuth 2.0 JWT validation for user and workload federation by production pilot. | A07; API2 | mTLS identity derives from validated SANs, not display names. JWT validation uses an algorithm allowlist and verifies signature, issuer, audience, expiry, not-before, and token type; key refresh fails safely. Tokens are never accepted from URL query strings. | Popular enterprise caches support TLS/mTLS and external identity integrations. Redis ACL tokens/passwords are simpler; managed services commonly integrate cloud IAM or OIDC. |
| SEC-008 | P1 | Enforce MFA for human administrative access through the configured identity provider and maintain a tightly controlled break-glass path. | A07; API2 | Admin roles reject non-MFA assurance where the IdP exposes it. Break-glass credentials are offline, short-lived after activation, independently approved, rate-limited, and fully audited. | Managed Couchbase, Redis, and cloud consoles rely on enterprise SSO/MFA; self-managed cache daemons usually delegate MFA to surrounding identity infrastructure. |
| SEC-009 | P0 | Resist credential guessing, token replay, and authentication resource exhaustion. | A07, A10; API2, API4 | Per-principal and per-source throttles apply before expensive cryptography where safe. Failed authentication has bounded work and generic errors. Short-lived credentials, revocation, rotation, clock-skew limits, and replay controls for privileged one-time operations are tested. | Redis and other servers offer connection and ACL controls; managed products add WAF/rate limiting and short-lived cloud identities. The server must protect each native protocol directly. |
| SEC-010 | P1 | Do not implement a standalone password database unless a partner requirement cannot be met through mTLS or OIDC. | A04, A07 | If emergency local passwords are added, they use a current memory-hard password hash, unique salts, constant-time verification, password policy aligned to current OWASP guidance, and migration/version fields. No recoverable passwords are stored. | Redis ACLs commonly use password hashes; enterprise platforms often integrate LDAP/OIDC. Delegating primary authentication reduces sensitive credential scope. |

### 16.4 Authorization and tenant isolation

| ID | Priority | Requirement | OWASP coverage | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|---|
| SEC-011 | P0 | Centralize deny-by-default authorization for tenant, collection, key/document, index, field, query, source, secret, function, backup, and cluster operations. | A01; API1, API3, API5 | Each handler calls the same policy layer after object resolution and before data access. Unit and integration tests prove denied direct-object references for REST, gRPC, SQL, and bootstrap APIs. Missing policy or policy-service failure denies access. | Redis ACLs restrict commands and key patterns; Couchbase provides roles over buckets/scopes/collections; Aerospike roles grant data and administrative privileges. The proposed resource hierarchy is more granular because it includes sources and functions. |
| SEC-012 | P0 | Derive tenant and principal context from validated identity and server-side policy, never solely from request fields or SQL session variables. | A01; API1 | Changing tenant IDs, collection IDs, function IDs, source IDs, or encoded object references cannot cross boundaries. Cache keys and index namespaces include an internal tenant identifier. | Multi-tenant managed caches isolate accounts/clusters and namespace data. Self-managed caches often expect separate instances; this product must make shared-mode isolation explicit. |
| SEC-013 | P1 | Enforce property-level authorization on writes, filters, projections, sort keys, SQL columns, computed fields, and error metadata. | A01; API3 | A caller cannot infer a forbidden field through filtering, sorting, counts, timing-sensitive existence errors, explain plans, or function inputs. Schema changes cannot silently expose a new field to existing roles. | Couchbase RBAC primarily scopes data services and collections; many caches rely on application-layer field controls. Native property policy is needed for a schema-aware shared service. |
| SEC-014 | P1 | Separate data-plane, schema/index, connector, function publisher, security administrator, backup operator, and cluster operator privileges. | A01; API5 | No built-in non-emergency role can both publish executable code or sources and grant itself access to execute/read them. Destructive and security-sensitive actions require explicit permissions. | Redis ACL categories and enterprise roles divide command groups; Couchbase and Aerospike offer predefined administrative roles. This design adds separation for hydration and user code. |
| SEC-015 | P1 | Apply per-tenant quotas and isolate mutable caches, Wasm instances, connector pools, temporary SQL state, query plans, metrics labels, and secret references. | A01, A10; API4 | Adversarial tests show one tenant cannot read another tenant's data or exhaust all worker slots, file descriptors, memory budget, connector connections, or audit capacity. Reused buffers and function memories are cleared or proven overwritten. | Managed caches enforce plan/cluster quotas; Hazelcast and Couchbase use partitioning and resource controls. Strong shared-process isolation must be demonstrated, not assumed. |

### 16.5 REST, gRPC, SQL, and bootstrap API security

| ID | Priority | Requirement | OWASP coverage | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|---|
| SEC-016 | P0 | Use TLS 1.2 or newer for every remote endpoint, prefer TLS 1.3, and support certificate rotation without unsafe fallback. | A02, A04; API8 | Weak protocols/ciphers and plaintext downgrade are rejected. Hostname/SAN verification is mandatory for clients and connectors. Expiry metrics and reload tests are included. | Redis, Garnet, Hazelcast, Aerospike, Ignite, and Couchbase provide TLS; managed variants automate certificate handling. |
| SEC-017 | P0 | Validate every request against a bounded schema before execution. | A05, A10; API4, API8 | Limits cover body/message bytes, field count, string and array length, nesting, numeric overflow, Unicode normalization policy, batch size, result limit, sort keys, expression nodes, and pagination. Unknown security-relevant fields are rejected. | Redis limits protocol/query inputs through command grammars and configuration; document/SQL platforms validate typed requests. Explicit cross-protocol limits prevent parser and allocator abuse. |
| SEC-018 | P0 | Enforce layered resource admission control. | A10; API4, API6 | Per-IP, principal, tenant, method, and operation budgets cover requests, bytes, concurrent streams, stream duration, scan candidates, returned rows, sort memory, SQL planning, hydration, Wasm fuel, and background work. Rejection is fast, observable, and does not allocate proportional to attacker input. | Cache servers expose max clients, memory, command timeouts, and query limits; cloud services add quotas. The product needs a unified budget because a single query spans multiple engines. |
| SEC-019 | P0 | Restrict HTTP methods and content types, disable permissive CORS, and do not expose administrative routes on the public data listener by default. | A02; API8, API9 | Unsupported methods return 405, media types return 415, JSON endpoints reject form/XML bodies, and CORS is off unless explicitly allowlisted. Admin and metrics listeners support separate bind addresses and identity policies. | Mature servers separate management and data ports or recommend network segmentation. Redis has no browser CORS surface; a REST API must add these protections. |
| SEC-020 | P0 | Protect every gRPC method and stream; disable reflection in production by default. | A01, A02; API5, API8, API9 | Authentication, authorization, deadlines, message limits, concurrent-stream limits, and cancellation work for unary and streaming RPCs. Reflection, debug services, and detailed status messages require an administrator-only listener. | gRPC-based infrastructure commonly uses interceptors, mTLS, and private reflection. Hazelcast and Aerospike smart clients similarly authenticate before topology/data operations. |
| SEC-021 | P0 | Return safe, stable errors with correlation IDs. | A02, A10; API8 | External errors never include stack traces, source credentials, SQL literals, filesystem paths, mmap offsets, internal IPs, topology secrets, key material, or document values. Logs retain only approved diagnostic context. Error behavior is consistent across REST, gRPC, and SQL. | Popular caches return protocol error codes while retaining server diagnostics. SQL systems sanitize client errors in production configurations. |
| SEC-022 | P1 | Maintain an authoritative API and listener inventory with ownership, authentication mode, version, exposure, and retirement date. | A02; API8, API9 | CI detects undocumented routes/RPCs; deprecated versions have telemetry and a removal policy. Experimental endpoints cannot be enabled in production accidentally. | Mature vendors publish versioned command/API references and support matrices. The inventory closes the gap between code and documentation. |
| SEC-023 | P1 | Protect writes and privileged operations from unintended replay and duplicate execution. | A08, A10 | Mutating APIs support idempotency keys or conditional versions where appropriate. Bootstrap joins, restore, role changes, source changes, and function publication bind approval to request content and expire promptly. | Cache protocols use atomic commands and version checks; managed APIs add idempotency tokens for control-plane operations. |

### 16.6 Query, SQL, serialization, and injection safety

| ID | Priority | Requirement | OWASP coverage | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|---|
| SEC-024 | P0 | Represent native filters as a typed AST; never evaluate request text through a host-language `eval`, shell, or dynamically generated Rust/native code. | A05; API8 | The parser has depth/node/token limits and property/fuzz tests. Unknown operators and types fail before planning. No query value can become code or a filesystem/process argument. | Redis Search, Aerospike expressions, Hazelcast predicates, and Couchbase SQL++ use defined query languages rather than host-language evaluation. |
| SEC-025 | P0 | Parse SQL with DataFusion and use parameter binding; forbid string concatenation of user values into source or internal SQL. | A05 | Multi-statement requests, DDL, DML, file/object-store functions, unsafe external tables, unapproved extensions, and non-allowlisted functions are rejected in the read-only endpoint. Injection tests cover literals, comments, Unicode, identifiers, prepared parameters, and nested expressions. | Ignite and Couchbase expose SQL-like engines with permissions and prepared statements. Redis Search uses a purpose-built query grammar and parameter substitution. |
| SEC-026 | P0 | Use allowlisted prepared templates for PostgreSQL hydration and separate identifiers from values. | A05; API10 | Values are always bound parameters. Dynamic table/column names map from administrator-defined identifiers, never raw client strings. Source roles are read-only and restricted to required schemas/tables. | Database-backed cache loaders such as Hazelcast MapStore and Ignite CacheStore delegate secure query construction to connector/application code; built-in hydration must enforce it centrally. |
| SEC-027 | P0 | Use safe, bounded JSON and Protobuf decoding; never deserialize arbitrary native objects or execute constructors/hooks from data. | A05, A08, A10 | Decoders reject oversized, deeply nested, duplicate-security-field, invalid UTF-8, and malformed length inputs. Cross-version compatibility and unknown-field behavior are tested. Fuzzing covers each public and replication decoder. | Redis RESP, Aerospike wire protocols, and gRPC products use constrained protocol decoders rather than language-native object serialization. |
| SEC-028 | P1 | Normalize and escape untrusted text at its output context, including logs, metrics, SQL identifiers, traces, and administrative displays. | A05, A09 | CR/LF and control characters cannot forge log entries; attacker-controlled values never become metric label names or unbounded cardinality; HTML/terminal output consumers receive encoded data. | Mature observability stacks sanitize logs and limit labels. Cache servers avoid echoing arbitrary values in management views where possible. |

### 16.7 Hydration and outbound connector security

| ID | Priority | Requirement | OWASP coverage | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|---|
| SEC-029 | P0 | Treat every hydration destination and response as untrusted; permit only administrator-created source definitions. | A01, A06; API7, API10 | Data-plane callers select a source by opaque authorized ID but cannot supply a URL, host, port, TLS mode, headers, or credentials. Production source creation is a separate privileged operation. | Hazelcast MapStore, Ignite CacheStore, and Redis ingestion products use operator-configured connectors. Application-driven cache-aside otherwise leaves this policy to the application. |
| SEC-030 | P0 | Prevent SSRF with scheme, destination, port, and DNS/IP controls. | A10; API7 | Production allows HTTPS and explicitly configured database protocols only. The resolver blocks loopback, unspecified, multicast, link-local, private ranges unless narrowly allowlisted, and cloud metadata endpoints. It validates all resolved addresses immediately before connection. `file`, `gopher`, local sockets, and arbitrary proxy schemes are rejected. | Connector products use allowlisted endpoints and network policies; managed services combine this with private networking. Generic Redis cache-aside has no server-side fetcher and therefore no equivalent SSRF surface. |
| SEC-031 | P0 | Defend against DNS rebinding, redirect pivots, and credential forwarding. | API7, API10 | Redirects are disabled by default; if enabled, every hop is reauthorized and capped. DNS is re-resolved under policy for each new connection. Authorization, cookies, client certificates, and custom secret headers are not forwarded to a different origin. Hostname and certificate verification cannot be disabled in production. | Secure HTTP clients and managed connectors limit redirects and verify TLS. The product must add policy because outbound hydration is part of the server trust boundary. |
| SEC-032 | P0 | Bound connector time, bytes, decompression, parsing, and concurrency. | A10; API4, API10 | Connect, TLS, first-byte, total, idle, response-size, compression-ratio, row-count, and connection-pool limits are enforced. Circuit breakers, cancellation, backpressure, and retry budgets prevent retry storms. Partial or invalid responses never enter the cache as trusted data. | Popular loader frameworks offer timeouts, pools, retries, and circuit breakers, while managed ingestion products expose pipeline limits. |
| SEC-033 | P1 | Run connectors with least privilege and enforce outbound network policy outside the process. | A01, A06; API7, API10 | Database accounts are read-only and source-specific. Kubernetes NetworkPolicy/cloud firewall/proxy rules restrict egress to declared sources. Connector access is audited, and compromise of one source credential cannot access another source or the control plane. | Managed cache/data services use VPC/private endpoints, security groups, and scoped service roles; self-managed loaders rely on deployment controls. |

### 16.8 Wasm and custom-logic security

| ID | Priority | Requirement | OWASP coverage | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|---|
| SEC-034 | P0 | Validate, version, hash, and authorize every Wasm module before registration; deny all capabilities by default. | A01, A03, A08; API5 | Only approved Wasm features/imports are accepted. WASI, filesystem, sockets, clocks, randomness, environment, subprocesses, dynamic linking, and host memory are unavailable unless a separately reviewed capability requires them. Registration records publisher, tenant, hash, policy, and signature status. | Redis Functions/Lua and Aerospike UDFs restrict execution APIs; Hazelcast entry processors run within platform constraints. Wasm provides a narrower capability model if imports remain deny-by-default. |
| SEC-035 | P0 | Enforce hard execution limits independent of guest cooperation. | A10; API4, API6 | Wasmtime fuel or epoch interruption, wall deadline, linear-memory maximum, stack limit, table/instance limit, output limit, candidate limit, and concurrency quota are tested with infinite loops, memory growth, traps, and adversarial modules. Cancellation releases resources promptly. | Redis applies script time controls; other data grids warn that server-side code can block or consume resources. Wasmtime metering permits more granular containment. |
| SEC-036 | P0 | Preserve tenant and request isolation across Wasm invocations and pooled instances. | A01, A08 | A function receives only authorized projected fields and immutable context. Host calls repeat authorization. Linear memory and host buffers are new, zeroed, or demonstrably overwritten before cross-tenant reuse. Traps cannot leak previous input or host diagnostics. | Enterprise function systems isolate invocation context; cache scripting engines limit accessible commands/keys through ACLs. |
| SEC-037 | P1 | Require deterministic, side-effect-free logic for computed indexes and make residual function cost visible. | A06, A08, A10 | Computed-index functions cannot use nondeterministic capabilities and are pinned by content hash. Function change requires index rebuild/version migration. Query explain and metrics report candidate count, invocations, fuel, traps, and time. | Redis and Couchbase distinguish deterministic query/index expressions from more general functions. Aerospike expressions are bounded and server-evaluated. |
| SEC-038 | P1 | Establish a function promotion workflow. | A03, A08; API5 | Development may accept unsigned tenant modules; production can require an allowlisted signer, two-person approval, static policy scan, test corpus, vulnerability record, and staged rollout/rollback. Revocation prevents new calls and preserves audit evidence. | Managed extension ecosystems use signed packages and administrator-controlled deployment. Redis Functions and UDF systems require privileged registration. |

### 16.9 Cryptography, storage, mmap, WAL, backups, and secrets

| ID | Priority | Requirement | OWASP coverage | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|---|
| SEC-039 | P0 | Use maintained cryptographic libraries and approved authenticated algorithms; never design custom cryptography. | A04 | A crypto inventory identifies purpose, library, algorithm, key size, nonce rules, owner, and rotation. Unsupported/legacy algorithms are rejected. Random values come from the OS CSPRNG. | Popular cache servers rely on TLS libraries and cloud KMS integrations rather than proprietary ciphers. |
| SEC-040 | P1 | Support envelope encryption at rest for immutable segments, mutable state, WAL, snapshots, and backups. | A04 | Each file/segment or bounded unit uses authenticated encryption with unique nonces and contextual associated data containing tenant/collection/file/version identifiers. Tampering, truncation, swapping, rollback, and wrong-key tests fail closed before records are exposed. | Redis Enterprise, Couchbase, Aerospike, and managed cloud caches provide encryption-at-rest options, often backed by platform storage/KMS. Open-source deployments frequently rely on encrypted disks; native envelopes add tenant and backup portability. |
| SEC-041 | P1 | Keep data-encryption keys separate from data and support AWS KMS, Azure Key Vault/Managed HSM, and a vendor-neutral secret/KMS interface. | A04 | Root keys never appear in data files, images, repositories, command lines, or logs. Key versions are recorded safely; rotation, rewrap, revocation, restore, regional failure, and lost-access procedures are tested. Workload identity is preferred to static cloud keys. | Managed Redis/Couchbase services integrate cloud KMS; enterprise products integrate vaults. Self-managed servers often depend on disk encryption and external secret stores. |
| SEC-042 | P0 | Authenticate persistent metadata and validate mmap/WAL structures before trusting offsets, lengths, checksums, versions, or paths. | A08, A10 | Parsers use checked arithmetic and bounds checks; corruption cannot produce out-of-bounds access or arbitrary file reads. Cryptographic authentication protects security-sensitive manifests; ordinary checksums are used only for accidental corruption. Fuzzed/corrupt files fail predictably. | Aerospike, RocksDB-like engines, Redis persistence, and Garnet validate log/storage records and checksums. Authenticated metadata is additionally needed where malicious tampering is in scope. |
| SEC-043 | P1 | Define secure deletion and retention semantics for mmap segments, WAL, snapshots, replicas, logs, and backups. | A04, A06 | Tenant deletion issues tombstones, compacts live storage, expires backups per policy, removes indexes and caches, and supports crypto-shredding by key destruction. Documentation states that immediate physical erasure on SSD/object storage cannot always be guaranteed. | Database products use tombstones, compaction, backup retention, and encryption-key retirement. Managed services document deletion windows. |
| SEC-044 | P0 | Centralize secret references and their complete lifecycle. | A02, A04 | Secrets are referenced by opaque IDs, encrypted in configuration/state, redacted from API responses and diagnostics, hot-reloadable, rotatable, revocable, expiring where supported, and auditable. Production rejects plaintext secret fields and file permissions broader than the service identity. | Enterprise caches integrate Vault, Kubernetes secrets, KMS, or Key Vault; basic open-source servers commonly accept files/environment variables. |
| SEC-045 | P0 | Keep backups encrypted, authenticated, least-privilege, and restore-tested. | A04, A08 | Backup writers cannot read unrelated storage; restore verifies manifest signature/MAC, file hashes, tenant/cluster binding, version compatibility, and authorization before replacement. Quarterly restore tests prove RPO/RTO and do not overwrite a running cluster without explicit guarded approval. | Redis, Couchbase, Aerospike, and cloud services provide snapshot/backup tooling with access-control and encryption options. Restore validation quality is a commercial trust factor. |

### 16.10 Cluster, bootstrap, and replication security

| ID | Priority | Requirement | OWASP coverage | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|---|
| SEC-046 | P1 | Give every cluster and node a unique cryptographic identity and require mTLS for all inter-node traffic. | A01, A04, A07 | Certificates bind node ID, role, cluster ID, and approved DNS/SAN identity. A valid certificate from another cluster, a removed node, or a client identity cannot join or replicate. Rotation does not create a plaintext window. | Redis, Hazelcast, Aerospike, Ignite, and Couchbase support TLS; enterprise deployments commonly use mutual authentication and private networks. |
| SEC-047 | P1 | Authorize membership changes and bind bootstrap/join credentials to a cluster, node, role, address policy, and short expiry. | A01, A07, A08; API5 | A data-plane identity cannot add nodes. Join tokens are single-use or replay-resistant and never reveal long-lived secrets. Add, remove, promote, fence, and certificate changes are audited and require quorum/administrative policy. | Distributed caches use cluster credentials, seed lists, and administrator-controlled membership. Managed services mediate changes through a control plane. |
| SEC-048 | P1 | Authenticate topology snapshots/updates and prevent downgrade, replay, and malicious redirection. | A08; API10 | Bootstrap and watch responses are delivered over an authenticated channel and include cluster ID, monotonic epoch/version, expiry, and authorized endpoints. Clients reject stale epochs, unexpected clusters, invalid node identities, and non-allowlisted address classes. | Redis Cluster clients validate slots and redirects within a configured cluster; Aerospike and Hazelcast smart clients maintain authenticated topology views. |
| SEC-049 | P1 | Validate and bound replication frames and recovery state. | A05, A08, A10 | Frames have protocol version, maximum length, sequence/term, shard identity, integrity protection, and replay/order validation. Replication cannot name arbitrary filesystem paths or tenants. Snapshot install is staged and verified before activation. | Mature distributed stores version and checksum replication logs/snapshots. mTLS and cluster authorization protect peers in secure editions/deployments. |
| SEC-050 | P1 | Preserve fencing and authorization under partitions, failover, restore, and clock anomalies. | A06, A08, A10 | Jepsen-style and adversarial tests show an old primary cannot accept authorized writes after lease/term loss. Security policy, revocation, and tenant boundaries remain effective during degraded mode. No fail-open path is introduced solely to improve availability. | Redis Cluster, Aerospike, Hazelcast CP constructs, and distributed databases use epochs/terms/quorum or documented availability tradeoffs. Security behavior during failover must be explicit. |

### 16.11 Containers, Kubernetes, AWS, and Azure hardening

| ID | Priority | Requirement | OWASP coverage | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|---|
| SEC-051 | P0 | Ship a minimal, non-root, immutable container. | A02, A03 | The image has a fixed unprivileged UID/GID, no shell/package manager unless justified, read-only root filesystem, writable data/tmp mounts only, no privileged mode, no host PID/network, no Docker socket, no privilege escalation, and all Linux capabilities dropped unless documented. | Official cache images commonly run as a service user; hardened Helm/operators add security contexts. Minimal/distroless images reduce supply-chain and post-exploitation surface. |
| SEC-052 | P1 | Ship restrictive Kubernetes manifests and Helm defaults. | A02, A10 | Defaults include restricted Pod Security compatibility, seccomp RuntimeDefault, resource requests/limits, dedicated service account, automount token disabled unless needed, NetworkPolicy for ingress/egress, encrypted/external secrets, namespace scoping, PDB, probes, and controlled persistent volumes. No wildcard RBAC or broad hostPath is used. | Redis, Hazelcast, Aerospike, Ignite, and Couchbase operators/charts expose security contexts, network policies, TLS, and resource controls with varying defaults. |
| SEC-053 | P1 | Provide AWS and Azure reference architectures based on private networking and workload identity. | A01, A02, A04, A06 | AWS uses private subnets/security groups, IMDSv2 where applicable, IAM roles for service accounts/tasks, KMS, Secrets Manager, encrypted EBS/S3, and private endpoints. Azure uses VNet/NSG/private endpoints, Managed Identity, Key Vault, encrypted disks/storage, and equivalent logging. Public data/admin exposure is opt-in and guarded. | ElastiCache/Azure Managed Redis and vendor clouds default to private network integration and platform identity/encryption. Self-managed products supply cloud deployment guides/operators. |
| SEC-054 | P1 | Separate data, administration, metrics, cluster, and connector network paths. | A01, A02; API8 | Each listener has independent bind address, certificate trust, authorization, and rate policy. Reference deployments use firewalls/security groups/network policies so clients cannot reach cluster or connector control paths. | Enterprise cache deployments use port separation, private subnets, firewalls, and management networks. |

### 16.12 Logging, detection, incident response, and privacy

| ID | Priority | Requirement | OWASP coverage | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|---|
| SEC-055 | P0 | Emit structured security events for authentication, authorization failures, administrative changes, source/secret access, function lifecycle, topology, backup/restore, integrity failures, policy drift, and resource-limit abuse. | A09; API8 | Events include UTC time, correlation ID, principal/tenant IDs, action, target opaque ID, outcome, policy/reason code, node, and credential ID where safe. They exclude tokens, keys, passwords, source credentials, document values, raw SQL literals, and sensitive headers. | Redis Enterprise, Couchbase, Aerospike, and Hazelcast enterprise offerings provide audit logging; open-source editions vary. Structured portable events support SIEM integration. |
| SEC-056 | P0 | Protect logging availability and integrity. | A09, A10 | Log injection is neutralized; local buffers are bounded; audit backpressure follows a documented fail-closed/fail-safe policy by event class; files have restrictive permissions and rotation; remote export uses authenticated TLS. Administrators cannot silently disable auditing without a separate event. | Mature products rotate logs and forward audit events to centralized systems. Cloud services integrate platform logging and retention controls. |
| SEC-057 | P1 | Provide detection rules and an incident-response runbook. | A09 | Alerts cover brute force, repeated cross-tenant denial, privilege escalation, new privileged credentials, unsigned/rejected functions, SSRF attempts, unusual hydration egress, integrity failures, audit interruption, topology churn, backup export, and sustained quota rejection. The runbook covers containment, credential/key rotation, forensics, notification, patching, and recovery. | Managed cache vendors integrate monitoring/SIEM and operate response teams; self-managed products provide events but customers build alerts. Useful default detections improve adoption. |
| SEC-058 | P1 | Classify and minimize collected data and make retention, export, deletion, and telemetry consent explicit. | A06; ASVS data-protection controls | Schemas can label sensitive fields; telemetry is opt-in and excludes values, keys, SQL literals, source URLs with credentials, and stable end-user identifiers. Tenant export/deletion includes cached data, indexes, functions, source metadata, logs where legally permitted, replicas, and backup expiry. | Managed data platforms provide retention and privacy controls; cache servers normally rely on TTL and instance deletion. Source-aware persisted cache data needs clearer lifecycle guarantees. |

### 16.13 Secure development and software supply chain

| ID | Priority | Requirement | OWASP coverage | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|---|
| SEC-059 | P0 | Pin and govern Rust, container, JavaScript/tooling, Protobuf, and infrastructure dependencies. | A03; SCVS | Lockfiles and base-image digests are committed. CI runs dependency vulnerability and license checks, rejects unapproved git/path dependencies and known malicious packages, identifies abandoned critical dependencies, and records review exceptions. | Major infrastructure projects use lockfiles, automated advisories, dependency bots, and release qualification. |
| SEC-060 | P0 | Run security-focused static analysis, unsafe-Rust review, fuzzing, property tests, secret scanning, and infrastructure scanning in CI. | A03, A05, A08, A10; SCVS | `unsafe` blocks are minimized, justified, and owned. Fuzz targets cover REST/gRPC/SQL/native query parsers, mmap/WAL/index readers, replication, snapshots, and Wasm host calls. Security-critical property tests cover authorization and tenant isolation. New secrets and critical scanner findings block merge. | Redis, Rust infrastructure projects, and database engines use sanitizers/fuzzing/static analysis; cloud-native projects scan manifests and containers. |
| SEC-061 | P0 | Produce signed release artifacts, container images, provenance, checksums, and CycloneDX or SPDX SBOMs from a protected build pipeline. | A03, A08; SCVS | Users can verify source tag, builder identity, artifact signature, digest, provenance, and SBOM. Release credentials are short-lived, protected from pull-request code, and require reviewed workflow changes. | Leading open-source infrastructure projects increasingly use Sigstore-style signing, SBOMs, and provenance; enterprise vendors sign packages and images. |
| SEC-062 | P1 | Operate a public vulnerability disclosure and patch process. | A03, A06 | `SECURITY.md` defines private reporting, supported versions, embargo coordination, CVE handling, severity method, and response targets. Critical reports are acknowledged within one business day and triaged within 24 hours; fix deadlines are risk-based and published. Downstream users receive signed advisories. | Mature cache vendors and foundations publish security advisories, CVEs, supported versions, and coordinated fixes. |
| SEC-063 | P1 | Require two-person review for identity, authorization, crypto, secrets, parser, Wasm host, unsafe Rust, build/release, and cluster-membership changes. | A03, A06, A08; SCVS | CODEOWNERS/branch protection enforce review; CI cannot be bypassed by ordinary maintainers; exceptions are time-bound and audited. Test evidence links to the affected threat/control entries. | Mature vendors use protected branches, specialist review, and controlled releases. Open governance should document the same expectations. |

### 16.14 Exceptional conditions, availability, and security testing

| ID | Priority | Requirement | OWASP coverage | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|---|
| SEC-064 | P0 | Define fail-closed behavior for identity, authorization, key access, integrity validation, cluster membership, and production security configuration. | A06, A10 | Fault injection for IdP/JWKS/KMS/secret store/audit sink/disk-full/clock-skew/corrupt-file/network-partition scenarios matches a documented matrix. Availability fallbacks never bypass tenant or policy boundaries. | Distributed caches document behavior under persistence, quorum, and authentication failures. Managed platforms use redundant control dependencies and conservative authorization caches. |
| SEC-065 | P0 | Contain panics and resource failures without exposing data or corrupting committed state. | A10 | Untrusted paths avoid unchecked indexing, arithmetic, allocation, recursion, and `unwrap`/`expect`. A failed request/function/connector cannot terminate unrelated tenant work. Disk-full, OOM pressure, cancellation, partial write, truncated WAL, and poisoned background task tests have deterministic recovery. | Production cache/database engines isolate connections, validate persistence, and use crash recovery; Rust memory safety helps but does not eliminate logic or resource-exhaustion failures. |
| SEC-066 | P0 | Maintain an automated OWASP negative-test suite for every release. | Top 10:2025; API Top 10:2023; ASVS | Tests cover access-control matrices, BOLA/BOPLA/BFLA, authentication bypass, injection, SSRF, unsafe API consumption, resource exhaustion, misconfiguration, deserialization, sensitive errors, log failure, integrity, supply chain, and exceptional conditions across REST, gRPC, SQL, and bootstrap. Results are retained as release evidence. | Vendors run internal security qualification; API gateways and scanners test common classes. Product-specific tests are essential because generic scanners cannot understand query, source, or cluster semantics. |
| SEC-067 | P1 | Validate security controls under realistic load and adversarial concurrency. | A01, A10; API4 | Benchmarks measure TLS/auth/policy/encryption overhead and attempt quota bypass via batching, multiplexed streams, many tenants, slow clients, retry storms, huge result sets, hydration fan-out, and Wasm. Security remains enabled in published production benchmarks. | Vendor benchmarks often publish TLS/auth configurations inconsistently. Reporting secure-mode performance makes comparisons credible. |

### 16.15 OWASP coverage matrix

| OWASP category | Primary requirements and evidence |
|---|---|
| Top 10:2025 A01 Broken Access Control | SEC-011 through SEC-015, SEC-020, SEC-029, SEC-046 through SEC-050; cross-protocol authorization tests |
| A02 Security Misconfiguration | SEC-002, SEC-003, SEC-016 through SEC-022, SEC-044, SEC-051 through SEC-054; production-profile and deployment scans |
| A03 Software Supply Chain Failures | SEC-034, SEC-038, SEC-059 through SEC-063; dependency policy, SBOM, signing, provenance, protected releases |
| A04 Cryptographic Failures | SEC-007, SEC-016, SEC-039 through SEC-046; crypto inventory, TLS tests, authenticated storage, KMS and rotation tests |
| A05 Injection | SEC-017, SEC-024 through SEC-028, SEC-049; parser fuzzing, prepared statements, identifier allowlists |
| A06 Insecure Design | SEC-001 through SEC-005, SEC-029, SEC-037, SEC-064; threat model, abuse cases, fail-mode matrix |
| A07 Authentication Failures | SEC-006 through SEC-010, SEC-046 through SEC-048; identity, token, mTLS, MFA, replay tests |
| A08 Software or Data Integrity Failures | SEC-023, SEC-027, SEC-034 through SEC-050, SEC-061; signed code/releases and authenticated persisted/replicated state |
| A09 Security Logging and Alerting Failures | SEC-028, SEC-055 through SEC-057; event schema, redaction, tamper/availability tests, alerts and runbook |
| A10 Mishandling of Exceptional Conditions | SEC-002, SEC-009, SEC-017, SEC-018, SEC-021, SEC-027, SEC-032, SEC-035, SEC-042, SEC-049, SEC-050, SEC-064 through SEC-067 |
| API1 Broken Object Level Authorization | SEC-011, SEC-012, SEC-015 |
| API2 Broken Authentication | SEC-006 through SEC-010 |
| API3 Broken Object Property Level Authorization | SEC-013 |
| API4 Unrestricted Resource Consumption | SEC-009, SEC-017, SEC-018, SEC-032, SEC-035, SEC-067 |
| API5 Broken Function Level Authorization | SEC-011, SEC-014, SEC-020, SEC-029, SEC-038, SEC-047 |
| API6 Unrestricted Access to Sensitive Business Flows | SEC-018, SEC-023, SEC-038, SEC-045, SEC-047 |
| API7 Server Side Request Forgery | SEC-029 through SEC-033 |
| API8 Security Misconfiguration | SEC-002, SEC-003, SEC-016 through SEC-022, SEC-051 through SEC-054 |
| API9 Improper Inventory Management | SEC-019, SEC-020, SEC-022 |
| API10 Unsafe Consumption of APIs | SEC-029 through SEC-033, plus response validation in the hydration requirements |

## 17. Observability requirements

| ID | Priority | Requirement | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|
| OBS-001 | P0 | Export Prometheus metrics and OpenTelemetry traces. | Metrics can be disabled or sampled; tracing propagates request context through hydration and SQL. | Popular cache servers expose metrics; OpenTelemetry provides vendor-neutral correlation. |
| OBS-002 | P0 | Report latency histograms by operation and outcome. | Histograms include p50/p95/p99 derivation without high-cardinality key labels. | Redis and managed caches expose command latency; enterprise monitoring systems aggregate percentiles. |
| OBS-003 | P0 | Report memory and storage categories independently. | Heap, memtable, mapped virtual bytes, resident bytes, index bytes, WAL, and compaction buffers are visible. | Garnet explicitly documents index, log, object, and read-cache memory. Aerospike publishes data/index capacity guidance. |
| OBS-004 | P0 | Report query stage metrics. | Candidate generation, document load, residual expression, Wasm, sort, projection, and serialization are timed. | Redis provides query explain and index statistics. SQL engines provide plan/operator timing. |
| OBS-005 | P0 | Report hydration freshness and source health. | Metrics include hits by freshness state, source latency, coalesced misses, retry count, circuit state, and LSN lag. | Redis RDI exposes pipeline status; normal cache metrics focus more heavily on hit rate and latency. |
| OBS-006 | P1 | Provide a slow-query log using normalized fingerprints. | Literal values and secrets are excluded; operators can retrieve the plan by fingerprint. | Redis provides slow logs and query explanation. SQL systems expose slow-query diagnostics. |
| OBS-007 | P1 | Report topology and replication health. | Per-shard role, epoch, log position, replica lag, migration, and failover metrics are exposed. | Redis, Aerospike, Hazelcast, and Garnet expose cluster and replication state through commands or management tools. |

## 18. Performance and benchmark requirements

| ID | Priority | Requirement | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|
| PERF-001 | P0 | Publish a reproducible benchmark harness. | One command generates data, starts the product and comparison target, runs tests, and produces machine-readable results. | Vendors publish benchmarks, but configurations are often difficult to reproduce. Full scripts and raw results should differentiate the project. |
| PERF-002 | P0 | Benchmark against Redis Search on equivalent hardware and durability. | Report all configuration, warmup, data model, result size, concurrency, and errors. | Redis Search is the closest direct competitor for indexed JSON/hash retrieval. |
| PERF-003 | P0 | Use one million documents and at least five indexed fields. | Data contains high/low cardinality strings, ranges, booleans, arrays, expirations, and updates. | This exercises the same indexing tradeoffs described by Redis, Aerospike, Hazelcast, and Couchbase. |
| PERF-004 | P0 | Report p50, p95, p99, and p99.9, not averages alone. | Results include throughput, errors, CPU, RSS, mapped bytes, disk I/O, page faults, and bytes returned. | Production cache value is dominated by tail latency and predictable resource use. |
| PERF-005 | P0 | Separate warm-cache and cold-page-cache scenarios. | The report identifies which files/pages were prewarmed and whether the OS page cache was cleared. | In-memory products often benchmark warm data; larger-than-memory designs must expose cold-read behavior honestly. |
| PERF-006 | P0 | Run mixed workloads. | At minimum: 90/10 reads/writes, 70/20/10 key/query/write, continuous TTL expiration, and hydration burst. | Real deployments mix reads, writes, maintenance, and replication rather than executing isolated operations. |
| PERF-007 | P1 | Benchmark maintenance interference. | Measure p99 during compaction, index build, snapshot, replica catch-up, and shard movement. | Aerospike explicitly discusses balancing index build with foreground latency. Managed caches market predictable maintenance behavior. |
| PERF-008 | P1 | Use performance gates in CI with noise-aware thresholds. | Correctness always gates; performance regression alerts use repeated baselines rather than one unstable run. | High-performance infrastructure projects use dedicated benchmark environments to avoid noisy CI conclusions. |

POC target goals, not public guarantees:

- Key retrieval p99 below 2 ms on the selected local test network
- Selective indexed query p99 below 10 ms for result limits at or below 100
- No index drift after ten million randomized mutations
- Data set larger than the configured application memory budget
- At least 30% lower effective memory/cost or 2x throughput at matched p99 in one partner-relevant workload
- Five-minute developer time to first successful indexed query

## 19. Source-available distribution and adoption requirements

| ID | Priority | Requirement | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|
| OSS-001 | P0 | Release the POC under Server Side Public License, Version 1 (SSPL v1.0), subject to final legal review before the first public distribution. Include the official license text verbatim and do not add an “or later version” grant unless explicitly approved. | Repository contains the SSPL v1.0 license text and third-party notices from day one. Release metadata identifies `SSPL-1.0`, dependency-license checks run in CI, and project materials describe the product as source-available rather than OSI open source. | MongoDB Community Server uses SSPL v1.0. Redis also provides source-available licensing options. |
| OSS-002 | P0 | Provide a five-minute quickstart. | A new user can start one container, create a collection, insert data, and issue a query without building source. | Redis and Valkey adoption benefits from simple startup and familiar clients. |
| OSS-003 | P0 | Publish architecture, limitations, roadmap, and benchmark methodology. | No experimental feature is presented as production-ready. | Garnet explicitly identifies itself as a research project while documenting architecture and compatibility. Transparency builds infrastructure trust. |
| OSS-004 | P0 | Provide contribution and security policies. | External contributors can run all required checks and report vulnerabilities privately. | Established open-source projects publish contribution, conduct, and security guidance. |
| OSS-005 | P0 | Keep telemetry off by default or explicitly opt-in. | The server operates fully without external communication and documents every collected field. | Infrastructure users are sensitive to unannounced telemetry; transparent opt-in supports trust. |
| OSS-006 | P1 | Establish compatibility and deprecation policies. | APIs and storage formats state support windows before the first stable release. | Redis protocol stability and mature client ecosystems reduce migration risk. |
| OSS-007 | P1 | Track active production organizations rather than stars alone. | Opt-in metrics and surveys distinguish development, CI, and production clusters. | Download and star counts can exaggerate adoption; commercial conversion depends on retained production use. |
| OSS-008 | P1 | Maintain a public design-partner program. | Partners receive roadmap influence and migration help in exchange for workload feedback and reference rights where possible. | Infrastructure startups commonly use design partners to convert technical adoption into validated commercial use. |

## 20. Financial viability requirements

| ID | Priority | Requirement | Acceptance criteria | How popular systems address it |
|---|---|---|---|---|
| FIN-001 | P1 | Meter effective indexed capacity, compute, requests, replication, and egress internally. | Per-tenant cost reports reconcile to cloud bills within an agreed tolerance. | Redis and cloud caches price by capacity, throughput, operations, or combinations. Index and replication amplification must be included even if customer pricing is simplified. |
| FIN-002 | P1 | Price managed service to maintain at least 70% gross margin, targeting 75-80%. | New plans satisfy `revenue > 3.3 x direct infrastructure and support cost`. | Managed infrastructure vendors rely on high gross margin to fund operations, support, and development. |
| FIN-003 | P1 | Offer a managed-cloud conversion path before charging for core functionality. | Community users can move without changing application APIs or data format. | Redis Cloud and managed database products monetize operational convenience and enterprise requirements. |
| FIN-004 | P2 | Provide enterprise/BYOC plans for security-sensitive customers. | Paid features include fleet operations, SSO, audit, managed upgrades, private networking, compliance, and support. | Redis, Hazelcast, Aerospike, Couchbase, and others monetize enterprise operation, security, and support. |
| FIN-005 | P1 | Do not fund full clustering until paid-pilot evidence exists. | Three credible paid pilots or equivalent commitments are required before the largest distributed-system investment. | This is a capital-efficiency gate rather than a competitor feature; it limits downside before product-market fit. |
| FIN-006 | P2 | Track conversion, retention, expansion, support cost, and CAC payback. | Targets: annual churn below 10%, NRR above 110%, CAC payback below 18 months, no customer above 15% of revenue. | These are standard recurring-infrastructure business health measures. |

## 21. POC scope and acceptance plan

### 21.1 POC Phase A scope

Phase A must include:

- Rust workspace and server lifecycle
- Single-node collection catalog
- Versioned schemas
- Put, get, delete, and batch get
- Equality, set-membership, and numeric/timestamp range indexes
- `AND`, `OR`, and residual built-in expressions
- TTL and correct index cleanup
- Immutable mmap data segments
- Immutable mmap equality/range index segments
- WAL and restart recovery
- Native query AST and explain output
- Restricted DataFusion SQL `SELECT`
- HTTP and PostgreSQL read-through hydration
- Single-flight miss coalescing
- Stale-while-revalidate and negative caching
- gRPC, REST, SQL, metrics, and health APIs
- Versioned threat model and OWASP ASVS 5.0.0 control matrix for implemented POC features
- Secure production profile with TLS, mTLS service identity, deny-by-default tenant/collection/operation authorization, and separate administrative listener
- Bounded REST, gRPC, SQL, query, hydration, and file-format inputs with per-principal/tenant resource limits
- SQL parameter binding, typed native query AST, and PostgreSQL prepared hydration templates
- HTTP hydration SSRF protections, destination allowlisting, TLS verification, redirect controls, and response limits
- Structured redacted security events and automated secret-leak tests
- Non-root, read-only-root-filesystem container configuration
- Dependency scanning, secret scanning, parser/storage fuzz targets, signed artifacts, provenance, and an SBOM
- Docker image and quickstart
- Reproducible Redis Search comparison benchmark
- SSPL v1.0 repository license text, source-available terminology, and third-party notices

Phase A should include, if time permits:

- Built-in computed expressions
- Wasmtime proof of concept for one predicate function
- Function resource limits and metrics

Phase A must exclude:

- Multi-node replication
- Multi-region operation
- GPU execution
- SQL joins and DML
- Full-text and vector search
- Complete Redis protocol compatibility
- Enterprise SSO administration, centralized policy, formal certification, and compliance-reporting features beyond the baseline security controls

### 21.2 POC Phase A exit criteria

The POC is successful when:

1. A new developer completes the quickstart in less than five minutes.
2. One million documents can be loaded with five indexed fields.
3. Native and SQL indexed queries return identical results.
4. Custom residual logic runs only after indexed candidate reduction.
5. The server can query a data set larger than its configured application memory budget.
6. Restart maps existing segments rather than loading all records into heap memory.
7. Ten million randomized mutations produce no detected index drift.
8. HTTP and PostgreSQL hydration demonstrate single-flight, stale responses, refresh, and source failure behavior.
9. Benchmark scripts compare matched configurations with Redis Search.
10. At least five prospective partners can understand and run the demonstration.
11. The production profile refuses plaintext remote listeners, anonymous data access, default credentials, unrestricted hydration destinations, and unsafe file permissions.
12. Cross-tenant and cross-role negative tests pass identically through REST, gRPC, and SQL.
13. Injection, malformed-input, oversized-request, query-complexity, rate-limit, SSRF, secret-redaction, and corrupt mmap/WAL tests pass.
14. All P0 controls applicable to Phase A have automated evidence; exceptions are documented with owners and expiry dates.
15. Release artifacts include verifiable signatures, provenance, checksums, and an SBOM, with no unresolved critical dependency or container findings.

### 21.3 POC Phase B scope

Phase B begins only after Phase A validation and adds:

- Three-node cluster
- Bootstrap topology API and Rust smart client
- Virtual shards
- Replication factor two or three
- Primary-replica WAL replication
- Failure detection and fenced primary promotion
- Replica-lag metrics
- Kubernetes deployment
- Inter-node mTLS, cryptographic node identity, authorized join tokens, authenticated topology updates, and secure certificate rotation
- Restrictive Kubernetes security context, service account, NetworkPolicy, secrets integration, and encrypted persistent-storage defaults
- Persistent snapshots
- Authenticated encrypted segments, WAL, snapshots, backups, and tested AWS KMS/Azure Key Vault integration
- Rolling restart demonstration
- Wasm function registration and versioning
- Signed/approved Wasm promotion, deny-by-default capabilities, tenant isolation, and resource enforcement
- SQL UDF integration

### 21.4 Partner demonstration

The partner demonstration must show:

1. Start the server from one container command.
2. Create a collection with typed fields and indexes.
3. Configure PostgreSQL and HTTP sources.
4. Hydrate one million product records.
5. Query by key, native filters, and SQL.
6. Register custom discount-eligibility logic.
7. Show index candidate reduction before custom logic.
8. Show mmap mapped size, RSS, page-fault-related metrics, and memory budget.
9. Change source data and show refresh/freshness metadata.
10. Disable the source and continue serving explicitly stale data.
11. Compare latency, throughput, memory, and cost proxy metrics with Redis Search.
12. Start once in development mode for convenience, then show the production profile with TLS, mTLS identity, role enforcement, and separated administration.
13. Attempt and visibly reject a cross-tenant query, SQL injection payload, oversized query, disallowed hydration destination, and runaway Wasm predicate without destabilizing valid traffic.
14. Show redacted audit events, the ASVS evidence matrix, SBOM, artifact signature, and current vulnerability scan.
15. Explain what remains experimental and what Phase B will add.

## 22. Competitive summary

| Capability | Proposed product | Redis | Hazelcast | Aerospike | Ignite | Garnet | Couchbase |
|---|---|---|---|---|---|---|---|
| Key cache | Yes | Core strength | Distributed maps | Primary-key records | Key-value APIs | RESP cache store | KV/document |
| Attribute indexes | Equality, range, membership, composite | Redis Search | Map indexes | Secondary and expression indexes | SQL indexes | Limited compared with search systems | Global secondary indexes |
| Custom filter logic | Typed expressions plus bounded Wasm | Lua/Functions and query expressions | Predicates and entry processors | Typed expressions and Lua UDFs for selected operations | SQL/functions | Lua and C# extensions | SQL++ and JavaScript UDFs |
| SQL | DataFusion wrapper | Proprietary search syntax | SQL | Query APIs, not general SQL | Calcite SQL | RESP, no comparable general SQL layer | SQL++ |
| Larger than memory | mmap immutable segments | RAM plus selected flash/tiering offerings | Product/edition dependent | Hybrid memory and all-flash options | Persistent storage profiles | Tiered storage and read cache | Memory plus disk-oriented services |
| Hydration | HTTP/API first, database, CDC | RDI and application cache-aside | MapStore/connectors | Application and connector patterns | CacheStore read/write-through | Application managed | Connectors/eventing patterns |
| Bootstrap | gRPC snapshot/watch plus smart routing | Cluster shards and redirects | Smart client discovery | Seed hosts and tend loop | Client discovery | RESP cluster behavior | SDK cluster map |
| GPU | Optional future batch accelerator | CPU-first; vector features | CPU-first | CPU/NVMe-first | CPU-first | CPU-first | CPU-first |
| Primary differentiation | Queryable source-aware cache with visible freshness | Broad in-memory data platform | Distributed data grid and stream processing | High-scale operational database | Distributed SQL/database and cache | High-performance Redis-compatible cache | Distributed JSON database |

## 23. Risks and mitigations

| Risk | Impact | Mitigation |
|---|---|---|
| mmap cold-page faults cause unstable p99 | High | Separate warm/cold SLOs, prewarm indexes, use local NVMe, bound scans, expose page-fault metrics, and maintain a hot metadata/read cache. |
| DataFusion adds analytical overhead to small point queries | High | Keep native API as the fast path; push SQL filters into native indexes; bypass Arrow materialization until a batch is required. |
| Wasm UDFs become a denial-of-service mechanism | High | Deny capabilities, apply fuel/epoch/memory/candidate limits, isolate pools, gate registration through RBAC, and expose per-function metrics. |
| Custom functions prevent index use | High | Split indexable predicates from residual logic; reject unbounded scans by default; provide computed indexes for deterministic expressions. |
| Building storage, query, SQL, hydration, and clustering at once exceeds team capacity | High | Phase A remains single-node. Phase B clustering requires partner and paid-pilot validation. |
| GPU work distracts from product-market fit | Medium | Keep GPU at P3 behind a 3x speed and 20% TCO improvement gate. |
| SSPL v1.0 obligations reduce adoption, packaging, or distribution options | High | Complete legal review before public distribution, publish clear licensing guidance, verify dependency and packaging compatibility, validate the license with design partners, and do not describe the project as OSI open source. |
| Source-available adoption does not convert to revenue | High | Build cloud conversion into APIs and formats, track retained production deployments, and validate willingness to pay before major infrastructure investment. |
| Benchmarks are challenged as unrealistic | High | Publish generators, raw data, versions, configurations, errors, warmup, and multiple workload profiles; invite independent reproduction. |

## 24. Decision gates

### Gate A - architecture prototype

Continue when:

- mmap segment lookup works safely
- mutable-to-immutable flush works
- equality and range queries match full scans
- DataFusion filter pushdown reaches native indexes
- one built-in custom expression works after candidate selection
- the first threat model covers query, SQL, mmap/WAL, hydration, and custom-logic trust boundaries
- typed query/SQL inputs, resource bounds, corrupt-segment handling, and authorization are part of the architecture rather than adapter-only checks

### Gate B - public POC

Continue when:

- all Phase A exit criteria pass
- benchmark methodology is reproducible
- five design partners have reviewed the product
- at least three partners agree that hydration/freshness solves a meaningful problem
- every applicable Phase A P0 security control has retained test evidence and no unexpired undocumented exception
- there are no known unresolved critical vulnerabilities in shipped code, dependencies, images, or deployment manifests; high findings have documented risk acceptance and remediation dates
- REST, gRPC, SQL, hydration, mmap/WAL, and container security tests pass in the production profile
- a public `SECURITY.md`, supported-version policy, signed artifacts, provenance, and SBOM are available

### Gate C - distributed pilot

Continue when:

- at least three credible paid pilots or equivalent commitments exist
- a production workload justifies clustering
- single-node correctness and recovery are stable
- one managed-cloud path has a credible gross-margin model
- inter-node identity, mTLS, membership authorization, topology authenticity, fencing, encrypted persistence/backups, secret rotation, and restrictive Kubernetes/cloud reference deployments pass adversarial tests
- an independent security architecture review has no unresolved critical finding and all high findings have an approved remediation plan

### Gate D - commercial launch

Continue when:

- at least ten production organizations retain usage for 90 days
- support burden is measurable and manageable
- paid conversion path requires no application rewrite
- tenant-level COGS supports at least 70% gross margin
- ASVS 5.0.0 Level 2 evidence covers the production product and Level 3 evidence covers the designated high-assurance subsystems, with exceptions explicitly disclosed
- an independent penetration test covers all external and internal trust boundaries and has no unresolved critical or high finding
- security incident response, on-call ownership, coordinated disclosure, patch delivery, key/certificate rotation, backup restoration, and customer-notification exercises have been completed
- security monitoring and audit retention are included in the managed-service cost and support model

## 25. Current architecture decisions requiring confirmation

The following should be treated as proposed decisions for the POC:

1. Rust is the primary implementation language.
2. Tokio, Tonic, Axum, and Tower form the network stack.
3. Apache DataFusion and Arrow provide the SQL layer.
4. Native point and filter queries do not require Arrow/DataFusion.
5. Immutable data and index segments are read-only mmap files.
6. Writes land in WAL plus a bounded mutable memtable before segment sealing.
7. Roaring bitmaps are the default equality/set posting format.
8. Range indexes use sorted immutable value/document-ID segments.
9. Common custom logic uses a typed non-Turing-complete expression AST.
10. Advanced custom logic uses Wasmtime with no default external capabilities.
11. GPU execution is deferred and optional.
12. Phase A is single-node; Phase B adds clustering after partner validation.
13. SSPL v1.0 is the selected source-available license, subject to final legal review before public distribution; include the official text verbatim and do not use an “or later version” grant unless explicitly approved.

## 26. Primary technical references

- [Redis Query Engine](https://redis.io/query-engine/)
- [Redis Search technical overview](https://redis.io/docs/latest/develop/ai/search-and-query/administration/overview/)
- [Redis programmability](https://redis.io/docs/latest/develop/programmability/)
- [Redis `CLUSTER SHARDS`](https://redis.io/docs/latest/commands/cluster-shards/)
- [Redis Cluster specification](https://redis.io/docs/latest/operate/oss_and_stack/reference/cluster-spec/)
- [Hazelcast predicates](https://docs.hazelcast.com/hazelcast/5.1/query/predicate-overview)
- [Hazelcast entry processors](https://docs.hazelcast.com/hazelcast/5.0/computing/entry-processor)
- [Aerospike expressions](https://aerospike.com/docs/develop/expressions/)
- [Aerospike secondary indexes](https://aerospike.com/docs/database/learn/architecture/data-storage/secondary-index)
- [Aerospike flexible storage](https://aerospike.com/docs/server/architecture/storage)
- [Aerospike client seed discovery](https://aerospike.com/docs/develop/client/go/connect/)
- [Ignite SQL engine](https://ignite.apache.org/docs/ignite3/latest/developers-guide/sql/calcite-based-sql-engine)
- [Garnet features and tiered storage](https://microsoft.github.io/garnet/docs/welcome/features)
- [Couchbase query UDFs](https://docs.couchbase.com/server/current/guides/javascript-udfs.html)
- [Apache DataFusion](https://datafusion.apache.org/)
- [DataFusion custom table providers](https://datafusion.apache.org/library-user-guide/custom-table-providers.html)
- [DataFusion UDFs](https://datafusion.apache.org/library-user-guide/functions/adding-udfs.html)
- [`memmap2`](https://docs.rs/memmap2/latest/memmap2/)
- [WebAssembly security](https://webassembly.org/docs/security/)
- [Wasmtime Rust API](https://docs.wasmtime.dev/api/wasmtime/)
- [RAPIDS cuDF](https://docs.rapids.ai/api/cudf/latest/index.html)

OWASP security references:

- [OWASP Application Security Verification Standard](https://owasp.org/www-project-application-security-verification-standard/)
- [OWASP ASVS releases](https://github.com/OWASP/ASVS/releases)
- [OWASP Top 10:2025](https://owasp.org/Top10/2025/)
- [OWASP API Security Top 10:2023](https://owasp.org/www-project-api-security/)
- [OWASP Software Component Verification Standard](https://owasp.org/www-project-software-component-verification-standard/)
- [OWASP Web Security Testing Guide](https://owasp.org/www-project-web-security-testing-guide/)
- [OWASP REST Security Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/REST_Security_Cheat_Sheet.html)
- [OWASP gRPC Security Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/gRPC_Security_Cheat_Sheet.html)
- [OWASP Authentication Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Authentication_Cheat_Sheet.html)
- [OWASP Authorization Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Authorization_Cheat_Sheet.html)
- [OWASP SQL Injection Prevention Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/SQL_Injection_Prevention_Cheat_Sheet.html)
- [OWASP NoSQL Security Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/NoSQL_Security_Cheat_Sheet.html)
- [OWASP SSRF Prevention Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Server_Side_Request_Forgery_Prevention_Cheat_Sheet.html)
- [OWASP Deserialization Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Deserialization_Cheat_Sheet.html)
- [OWASP Cryptographic Storage Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Cryptographic_Storage_Cheat_Sheet.html)
- [OWASP Secrets Management Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Secrets_Management_Cheat_Sheet.html)
- [OWASP Logging Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Logging_Cheat_Sheet.html)
- [OWASP Docker Security Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Docker_Security_Cheat_Sheet.html)
- [OWASP Kubernetes Security Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Kubernetes_Security_Cheat_Sheet.html)
- [OWASP Software Supply Chain Security Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Software_Supply_Chain_Security_Cheat_Sheet.html)
- [OWASP Secure Cloud Architecture Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Secure_Cloud_Architecture_Cheat_Sheet.html)
