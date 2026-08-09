# Srotara — Core Engine Requirements

**Document version:** 0.1  
**Date:** July 25, 2026  
**Status:** Draft for implementation review  
**Scope:** Single-node core engine, collection catalog, document storage, indexes, query execution, custom predicates, YAML bootstrap, and gRPC administration/data APIs  
**Related documents:** `srotara-detailed-requirements.md`, `srotara-product-plan.md`

## 1. Purpose

This document defines the first implementable slice of the Srotara core engine.

The engine will:

- Host multiple independent collections.
- Create collections from startup YAML or gRPC.
- Validate documents against an explicit collection schema.
- Maintain one primary index per collection.
- Maintain optional secondary indexes that resolve records through the primary index.
- Store and query persistent data structures directly through memory-mapped files.
- Support indexed filters and bounded custom predicates.
- Use Rust for all core engine and server implementation.

The first release is a single-node engine. The on-disk identities and APIs must leave room for partitions and subkeys, but clustering is not implemented in this phase.

## 2. Requirement language and priority

The terms **must**, **should**, and **may** are normative.

| Priority | Meaning |
|---|---|
| P0 | Required before the core engine milestone is complete |
| P1 | Required in the next engine milestone; the P0 design must not prevent it |
| P2 | Future capability |

## 3. Core concepts

| Term | Definition |
|---|---|
| Collection | A named, isolated set of documents sharing one versioned schema |
| Document | A set of field values associated with one unique primary key |
| Field | A named schema member with a value type and storage/index policies |
| Primary key | The single non-null, immutable field that uniquely identifies a document within a collection |
| Document ID | An internal, collection-local identifier used by secondary index postings |
| Record reference | The current physical location and version of a document record |
| Primary index | The authoritative mapping from primary key and document ID to the current record reference |
| Secondary index | A mapping from a normalized field value to document IDs |
| Indexed field | A field whose normalized value is maintained in a secondary index |
| Field cardinality | Whether a field contains one scalar value or a one-dimensional array of scalar values |
| Collection default TTL | The expiration duration applied when a document write does not provide its own expiration |
| Effective expiration | The absolute UTC timestamp calculated and stored for a committed document version |
| Predicate | Built-in or custom boolean logic applied to candidate documents |
| Segment | A versioned, checksummed file containing directly memory-mappable records or index structures |
| Manifest | The atomically published description of the current collection segments |

## 4. Architectural invariants

The following are non-negotiable invariants for the core engine:

1. A collection has exactly one primary-key field.
2. Primary keys are unique, non-null, and immutable.
3. A document visible through a secondary index must resolve to the same current document version visible through the primary index.
4. A write is not visible until its document record, primary-index change, and all secondary-index changes can become visible atomically.
5. Published segment files are immutable for the lifetime of a mapping.
6. Persistent records, primary indexes, secondary indexes, manifests, and write/recovery structures are file-backed and memory-mappable.
7. Query-serving structures are read directly from mapped bytes; startup must not deserialize an entire collection or index into heap-resident objects.
8. Small bounded runtime structures—file descriptors, mapping handles, request state, caches, statistics, and synchronization metadata—may use heap memory. They must not become a second full copy of stored data or indexes.
9. Secondary indexes are not authoritative. They can be rebuilt from the primary record store.
10. Custom code cannot bypass candidate limits, collection isolation, schema rules, or the primary-index visibility check.
11. A document at or beyond its effective expiration is invisible through both primary and secondary access paths, even before its bytes and index postings are physically reclaimed.

## 5. Scope

### 5.1 P0 scope

- Rust workspace and server lifecycle
- Multiple collections in one process
- YAML collection bootstrap
- gRPC collection creation, inspection, listing, and deletion
- Versioned collection schemas
- One primary-key field per collection
- All declared fields stored
- Scalar and one-dimensional scalar-array values for non-key fields
- Flat JSON documents with no nested objects or nested arrays
- String, numeric, date, and timestamp indexing
- Document put, get, delete, and batch get
- Client-streaming bulk document ingestion with per-document correlation
- Collection default TTL with optional document-level expiration
- Expiration enforcement across primary and secondary indexes
- Equality filters for all P0 index types
- Range filters for numeric, date, and timestamp indexes
- Boolean `AND`, `OR`, and `NOT`
- Field projection
- Correlated execution of multiple independent queries in one gRPC call
- Built-in residual predicates
- Mmap-native record, primary-index, secondary-index, and recovery structures
- Restart and crash recovery
- Checksums, bounds validation, and stable errors
- Metrics and query explain output
- Versioned Protobuf APIs and stable typed error details
- Liveness, readiness, server-information, and storage-status APIs

### 5.2 Explicitly out of scope

- Multi-node clustering, replication, and failover
- Partitions and subkeys as active routing behavior
- Schema alteration after collection creation
- Composite indexes
- Full-text, geospatial, or vector indexes
- Joins, SQL, and aggregations
- Hydration and external data sources
- Sorting by arbitrary unindexed fields
- User-supplied native libraries or server-side Rust plugins
- Sandboxed WebAssembly execution in the initial storage/index milestone; the ABI remains designed-in and implementation is deferred to a later phase
- In-place mutation of published mapped segments

## 6. Collection requirements

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| COL-001 | P0 | The engine must host multiple collections in one server process. | Documents with the same key in two collections remain isolated, and operations always require a collection identity. |
| COL-002 | P0 | Every collection must have a stable engine-generated `collection_id` and a user-defined unique `name`. | Rename-independent files and internal references use `collection_id`; catalog lookup by name returns one collection. |
| COL-003 | P0 | Collection names must be 1–128 UTF-8 bytes and match `^[A-Za-z][A-Za-z0-9_-]*$`. | Invalid, reserved, duplicate, and case-colliding names are rejected with a stable error. |
| COL-004 | P0 | Collection names are case-sensitive, but two names differing only by Unicode or ASCII case must be rejected in P0. | `Products` cannot coexist with `products`; the behavior is identical on all supported filesystems. |
| COL-005 | P0 | A collection must be creatable from startup YAML and through gRPC. | Equivalent definitions produce identical normalized collection descriptors. |
| COL-006 | P0 | Collection creation must be idempotent when name, request ID, and normalized schema match. | Retrying a timed-out create request returns the existing collection without creating new files. |
| COL-007 | P0 | Reusing a collection name with a different schema must fail with `COLLECTION_ALREADY_EXISTS`. | The existing collection remains unchanged. |
| COL-008 | P0 | YAML bootstrap must be reconciliatory, not destructive. | Missing runtime collections are not deleted merely because they are absent from a later YAML file. |
| COL-009 | P0 | A collection definition must carry `schema_version`, initially `1`. | All segments and records identify the schema version used to encode them. |
| COL-010 | P0 | Collection creation must either publish the complete catalog/filesystem state or publish nothing. | Fault injection at each creation step leaves no visible half-created collection after restart. |
| COL-011 | P0 | Collection deletion must require an explicit gRPC request and be asynchronous for non-empty collections. | The collection becomes unavailable, active readers complete against their pinned read view, and files are reclaimed only when safe. |
| COL-012 | P1 | The catalog design must support schema evolution without changing `collection_id`. | A future schema version can coexist with older record segments during migration. |

## 7. Field and schema requirements

### 7.1 Field descriptor

Every field must define:

| Property | Type | Required | Meaning |
|---|---|---:|---|
| `name` | string | Yes | Unique field name within the collection |
| `value_type` | enum | Yes | Logical scalar type, or element type when `cardinality` is `ARRAY` |
| `cardinality` | enum | No | `SCALAR` or `ARRAY`; defaults to `SCALAR` |
| `key` | boolean | Yes | Whether the field is the collection primary key |
| `index` | object or null | Yes | Secondary-index definition, if any |
| `nullable` | boolean | No | Defaults to `false` for the key and `true` otherwise |

P0 `value_type` values:

- `STRING`
- `INT64`
- `FLOAT64`
- `DECIMAL`
- `DATE`
- `TIMESTAMP`
- `BOOLEAN`
- `BYTES`

P0 secondary `index.type` values:

- `STRING`
- `NUMERIC`
- `DATE`
- `TIMESTAMP`

The index type is intentionally narrower than the field value type. The following compatibility rules apply to both scalar fields and array element types:

| `value_type` | Allowed `index.type` |
|---|---|
| `STRING` | `STRING` |
| `INT64`, `FLOAT64`, `DECIMAL` | `NUMERIC` |
| `DATE` | `DATE` |
| `TIMESTAMP` | `TIMESTAMP` |
| `BOOLEAN`, `BYTES` | Not indexable in P0 |

### 7.2 Schema rules

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| SCH-001 | P0 | A collection schema must contain at least one field and exactly one `key: true` field. | Zero or multiple keys are rejected before files are created. |
| SCH-002 | P0 | The primary key value type must be `STRING`, `INT64`, or `BYTES`. | Other key types are rejected with `INVALID_PRIMARY_KEY_TYPE`. |
| SCH-003 | P0 | The primary key is retained and primary-indexed without an ordinary secondary `index` descriptor. | Key lookup and key projection always work. |
| SCH-004 | P0 | Every declared field must retain its complete validated value. | Any declared field can be returned through projection or supplied to an authorized residual/custom predicate. |
| SCH-005 | P0 | A field may be indexed or non-indexed; storage is not configurable per field. | A non-indexed field remains retrievable after restart and compaction. |
| SCH-006 | P0 | The primary-key field must have `cardinality: SCALAR`. | Array primary keys are rejected with `INVALID_PRIMARY_KEY_TYPE`. |
| SCH-007 | P0 | Field names must be unique, 1–128 UTF-8 bytes, and match `^[A-Za-z][A-Za-z0-9_]*$`. | Duplicate, reserved, and invalid names are rejected. |
| SCH-008 | P0 | Names beginning with `_srotara_` are reserved for engine metadata. | User schemas cannot declare reserved fields. |
| SCH-009 | P0 | Unknown document fields must be rejected by default. | A document containing an undeclared field returns `SCHEMA_VIOLATION`. |
| SCH-010 | P0 | Null is accepted only for a nullable, non-key field. | Null keys and null values in non-nullable fields are rejected. |
| SCH-011 | P0 | String values must be valid UTF-8; P0 string indexes use exact binary UTF-8 ordering and matching with no implicit case folding. | The indexed behavior is deterministic across locales and operating systems. |
| SCH-012 | P0 | `INT64` must preserve signed 64-bit ordering. | Min/max and negative boundary tests pass. |
| SCH-013 | P0 | `FLOAT64` must define canonical handling for `-0`, infinities, and NaN. | `-0` equals `0`; infinities may be stored/indexed; NaN is rejected for indexed fields. |
| SCH-014 | P0 | `DECIMAL` must declare precision and scale and use a lossless scaled-integer representation. | Values exceeding precision or scale are rejected rather than rounded silently. |
| SCH-015 | P0 | `DATE` is an ISO-8601 calendar date encoded as signed days from `1970-01-01`. | Range and equality behavior is timezone-independent. |
| SCH-016 | P0 | `TIMESTAMP` is an instant encoded as signed UTC microseconds from the Unix epoch. | Inputs with offsets normalize to the same instant; an input without an offset is rejected. |
| SCH-017 | P0 | The normalized schema must have a deterministic canonical encoding and SHA-256 fingerprint. | YAML and gRPC definitions that are semantically equal have the same fingerprint. |
| SCH-018 | P0 | Any non-key field may have `cardinality: ARRAY`. | Arrays round-trip through write, read, restart, and compaction without loss. |
| SCH-019 | P0 | An array must contain only scalar elements of the field's declared `value_type`. | Mixed-type arrays, objects, and nested arrays are rejected with `SCHEMA_VIOLATION`. |
| SCH-020 | P0 | Empty arrays must be valid. | An empty array is retained and produces no secondary-index postings. |
| SCH-021 | P0 | P0 arrays must not contain null elements. | A nullable array field may be null as a whole, but `[value, null]` is rejected. |
| SCH-022 | P0 | Arrays must preserve element order and duplicates exactly as submitted. | Reading a document returns the same array ordering and multiplicity. |
| SCH-023 | P0 | Array element count and encoded byte length must be bounded by server configuration. | Oversized arrays are rejected before proportional index or predicate work occurs. |

### 7.3 Flat document shape

The engine accepts flat documents only. A JSON document must be a top-level object whose values are:

- A supported scalar
- `null`, when the field is nullable
- A one-dimensional array of supported scalars

The engine does not interpret or flatten nested JSON paths.

```json
{
  "product_id": "p-1001",
  "category": "book",
  "tags": ["rust", "database", "cache"],
  "price": 39.95,
  "available_regions": ["us-central", "us-east"]
}
```

The following values are invalid:

```json
{
  "manufacturer": {
    "name": "Example Corp"
  },
  "nested_arrays": [
    ["a", "b"],
    ["c"]
  ]
}
```

Applications must flatten nested documents before submission and declare the flattened fields in the collection schema. The engine does not prescribe a flattening algorithm or separator. Flattened names must follow the normal field-name rule; for example, an application may map `manufacturer.name` to `manufacturer_name`.

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| JSON-001 | P0 | A JSON document must be one top-level object. | Top-level arrays and scalar values are rejected. |
| JSON-002 | P0 | A document value must be a declared scalar, null, or one-dimensional scalar array. | Nested objects, nested arrays, and mixed arrays fail validation before storage changes. |
| JSON-003 | P0 | The engine must not automatically flatten or expand field names. | Input fields map exactly to declared schema names. |
| JSON-004 | P0 | JSON and typed gRPC ingestion must produce the same canonical document encoding. | Equivalent inputs from both adapters have identical stored values and index behavior. |

## 8. Collection configuration interfaces

### 8.1 Startup YAML

The server must accept a YAML file containing zero or more collection definitions.

```yaml
version: 1

collections:
  - name: products
    schema_version: 1

    expiration:
      default_ttl: 24h
      max_ttl: 7d
      document_override: SHORTEN_ONLY

    fields:
      - name: product_id
        value_type: STRING
        cardinality: SCALAR
        key: true
        nullable: false

      - name: category
        value_type: STRING
        cardinality: SCALAR
        key: false
        nullable: false
        index:
          type: STRING

      - name: tags
        value_type: STRING
        cardinality: ARRAY
        key: false
        nullable: false
        index:
          type: STRING

      - name: price
        value_type: DECIMAL
        cardinality: SCALAR
        precision: 18
        scale: 2
        key: false
        nullable: false
        index:
          type: NUMERIC

      - name: released_on
        value_type: DATE
        cardinality: SCALAR
        key: false
        nullable: true
        index:
          type: DATE

      - name: updated_at
        value_type: TIMESTAMP
        cardinality: SCALAR
        key: false
        nullable: false
        index:
          type: TIMESTAMP

      - name: internal_note
        value_type: STRING
        cardinality: SCALAR
        key: false
        nullable: true
        index: null
```

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| CFG-001 | P0 | YAML parsing must reject unknown properties and duplicate mapping keys. | Misspelled security- or storage-relevant properties cannot be ignored silently. |
| CFG-002 | P0 | The file format must contain a top-level format version. | Unsupported versions fail startup before serving traffic. |
| CFG-003 | P0 | The complete file must be parsed and validated before any collection is created. | A bad final collection does not cause earlier definitions to be partially applied. |
| CFG-004 | P0 | After validation, collections must be reconciled independently and reported individually. | One name conflict does not corrupt or partially recreate other collections. |
| CFG-005 | P0 | YAML-loaded collections must be visible through the same catalog and gRPC read APIs as gRPC-created collections. | No separate “static collection” behavior exists. |
| CFG-006 | P0 | For an existing collection with the same schema fingerprint, YAML reconciliation may update the expiration policy and increment the collection configuration version. | The new policy affects only later document commits and does not rewrite existing document expirations. |

### 8.2 gRPC collection administration

The P0 administration service must provide:

```text
CreateCollection
GetCollection
ListCollections
UpdateCollectionExpiration
DeleteCollection
GetCollectionOperation
GetCollectionStatus
GetStorageStatus
```

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| GRPC-001 | P0 | Protobuf definitions must be versioned and suitable for generated clients in multiple languages. | Rust plus at least one non-Rust generated client pass conformance tests. |
| GRPC-002 | P0 | `CreateCollection` must accept the same normalized descriptor supported by YAML. | Schema validation is shared rather than reimplemented in the transport layer. |
| GRPC-003 | P0 | Mutating calls must accept a caller-generated idempotency key. | Retrying a request is safe across connection loss and server restart. |
| GRPC-004 | P0 | All calls must support deadlines, cancellation, request-size limits, and stable typed errors. | Cancelled collection creation does not leave a visible partial collection. |
| GRPC-005 | P0 | `ListCollections` must use bounded, stable cursor pagination. | Large catalogs cannot create unbounded responses. |
| GRPC-006 | P0 | Delete must return a long-running operation identifier when file reclamation is not immediate. | Clients can observe completion without holding one RPC open. |
| GRPC-007 | P0 | `UpdateCollectionExpiration` must accept the expected collection configuration version and replace only the expiration policy. | Concurrent or stale updates fail with `CONFIG_VERSION_CONFLICT`; field schema and existing effective expirations remain unchanged. |
| GRPC-008 | P0 | Administration APIs must expose collection readiness, active manifest generation, visible/durable sequence, mutable-segment state, index state, pending reclamation, and degraded reason. | Integration tests and operators can wait on explicit state rather than sleep or parse logs. |

### 8.3 Protobuf V1 and server lifecycle

The repository must publish a versioned Protobuf package, initially `srotara.v1`. Protobuf is the canonical network representation; JSON is a driver convenience input that must normalize to the same typed values.

```text
Value =
  null
  | string
  | int64
  | float64
  | decimal
  | date
  | timestamp
  | boolean
  | bytes
  | homogeneous scalar array
```

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| API-001 | P0 | `srotara.v1` must define collection, schema, document, value, TTL, mutation, query, cursor, bulk, multi-query, status, and stable error messages before the corresponding server behavior is implemented. | Rust and at least one non-Rust generated client compile and pass shared wire-conformance fixtures. |
| API-002 | P0 | Typed Protobuf values must preserve `INT64`, fixed-scale `DECIMAL`, `BYTES`, `DATE`, and `TIMESTAMP` without JSON-number precision loss or locale dependence. | Boundary values round-trip through generated clients and canonical record encoding. |
| API-003 | P0 | gRPC error responses must map stable engine codes into documented gRPC status codes plus a versioned typed error-detail message. | Clients do not parse human-readable error strings. |
| API-004 | P0 | The server must provide `GetLiveness`, `GetReadiness`, and `GetServerInfo`. | The integration harness waits for catalog/storage readiness and retrieves version, commit, target, API version, format version, durability mode, and capabilities. |
| API-005 | P0 | Liveness must indicate process/service-loop health; readiness must remain false until catalog recovery, required mappings, listeners, and configured collections are usable. | An open TCP port alone cannot satisfy readiness. |
| API-006 | P0 | Graceful shutdown must stop admission, drain bounded inflight work, attempt a bounded background flush/seal, close listeners, and release mappings/files. | Integration tests restart immediately without orphan processes or stale data-directory locks. |
| API-007 | P0 | One process must hold an exclusive lock for each data directory. | A second process fails safely before mapping or changing files. |
| API-008 | P0 | Development mode may allow plaintext only on loopback; production-profile remote listeners must require the separately specified authentication/TLS policy. | Unsafe remote defaults cannot be enabled accidentally by omitting configuration. |
| API-009 | P0 | Document key, batch-key, single-query, and correlated batch-query reads must support an explicit typed Protobuf response format; unspecified requests retain the version-1 JSON response for compatibility. | Typed responses preserve every scalar/array type, contain no JSON payload, honor metadata omission, and return the same logical projection, ordering, cursor, and errors as JSON responses. |

## 9. Document requirements

The P0 data service must provide:

```text
PutDocument
PutDocuments
GetDocument
GetInt64Fields
DeleteDocument
BatchGetDocuments
QueryDocuments
ExecuteQueryBatch
```

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| DOC-001 | P0 | Every document mutation must identify a collection and include the primary-key field. | Missing collection or key fails before storage changes. |
| DOC-002 | P0 | `PutDocument` must implement insert-or-replace semantics. | Replacing a document removes obsolete secondary-index entries and adds new entries atomically. |
| DOC-003 | P0 | A primary key cannot be changed in place. | Changing the key requires delete plus insert and produces two explicit operations. |
| DOC-004 | P0 | Each committed mutation must receive a monotonically increasing collection-local sequence number and document version. | Primary visibility checks can reject stale index postings and uncommitted entries. |
| DOC-005 | P0 | `GetDocument` must read through the primary index. | A key lookup never scans record segments. |
| DOC-006 | P0 | Returned documents contain the requested declared fields plus the primary key and requested engine metadata. | Scalar and array values round-trip according to their declared types. |
| DOC-007 | P0 | Delete must publish a tombstone and remove the document from all query-visible indexes atomically. | The document is absent from key and filter reads at the same visibility boundary. |
| DOC-008 | P0 | Batch requests must have configured item and byte limits. | Oversized batches fail before allocating memory proportional to the claimed size. |
| DOC-009 | P0 | Single-document writes must be atomic; P0 does not require atomicity across a batch. | Batch responses report success or failure per item. |
| DOC-010 | P0 | Reads must pin a mapping-safe read view for the duration of the operation. | A query never uses an unmapped file or an uncommitted/mismatched record; P0 does not promise historical MVCC snapshot results during concurrent mutations. |
| DOC-011 | P0 | A long-lived INT64 point-read stream must bind one collection and field, correlate every lookup, preserve typed per-item errors, and remain bounded under a slow producer or consumer. | The public gRPC integration test covers hits, misses, malformed stream order, cancellation, arrays, authentication, and restart without rebuilding heap-native indexes. |

### 9.1 Bulk ingestion

`PutDocuments` must use a client-streaming or bidirectional-streaming gRPC API so drivers can load large datasets without one RPC per document or one unbounded request.

```text
PutDocuments(stream PutDocumentItem)
  -> stream PutDocumentResult
```

Each item carries a caller-defined `item_id` used only for correlation within the stream.

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| BULK-001 | P0 | Bulk ingestion must stream bounded document items and per-document results with backpressure. | Loading one million documents does not require buffering the complete dataset on client or server. |
| BULK-002 | P0 | `item_id` must be unique within one stream, bounded, opaque, and echoed in success or error results. | Drivers map out-of-order or interleaved responses to the correct input. |
| BULK-003 | P0 | Atomicity remains per document; one invalid document must not roll back successful independent items. | A mixed valid/invalid stream reports a result for every accepted item. |
| BULK-004 | P0 | Bulk writes must use the same schema validation, canonical encoding, logical commit, primary/index mutation, and durability path as `PutDocument`. | Single and bulk writes produce identical visible records and recovery behavior. |
| BULK-005 | P0 | Stream cancellation must stop accepting new items and release uncommitted buffers, permits, and mappings promptly. | Cancellation load tests show bounded retained work. |
| BULK-006 | P0 | The server must bound inflight documents, inflight bytes, per-document bytes, response buffering, and concurrent ingestion streams. | A slow or hostile producer cannot exhaust process memory. |
| BULK-007 | P0 | Drivers may retry individual failed items, but correlation IDs do not imply exactly-once execution. | Documentation states retry/idempotency behavior and tests tolerate a committed write whose response was lost. |

### 9.2 Expiration and TTL

Expiration is a collection policy with an optional per-document override. The collection policy is not part of the field schema.

Collection expiration configuration:

| Property | Type | Required | Meaning |
|---|---|---:|---|
| `default_ttl` | duration or null | No | TTL applied when a document does not provide `ttl` or `expire_at`; null means no default expiration |
| `max_ttl` | duration or null | No | Maximum duration from commit time permitted for a document version |
| `document_override` | enum | No | `DENY`, `SHORTEN_ONLY`, or `ANY`; defaults to `DENY` |

Document writes may provide:

| Property | Type | Meaning |
|---|---|---|
| `ttl` | positive duration | Expiration duration beginning at the successful commit time |
| `expire_at` | UTC timestamp | Absolute expiration instant |

The engine calculates one absolute effective expiration for each committed document version using this precedence:

```text
document expire_at
  -> document ttl
  -> collection default_ttl
  -> no expiration
```

Override policies:

| Policy | Behavior |
|---|---|
| `DENY` | A document cannot provide `ttl` or `expire_at`; the collection default applies |
| `SHORTEN_ONLY` | A document may expire earlier than the collection default, but never later; when the default is null, any finite document expiration is considered shorter than no expiration |
| `ANY` | A document may expire earlier or later than the default, but the resulting duration must not exceed `max_ttl` |

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| TTL-001 | P0 | The engine must support a nullable collection `default_ttl`. | A collection with a default expires writes that omit document expiration; a null default retains them indefinitely. |
| TTL-002 | P0 | The engine must support optional document `ttl` or `expire_at`, subject to the collection override policy. | Valid document overrides produce the expected effective expiration. |
| TTL-003 | P0 | A document write must not provide both `ttl` and `expire_at`. | The request is rejected with `INVALID_EXPIRATION` before any mutation occurs. |
| TTL-004 | P0 | TTL durations must be positive, bounded, and checked for timestamp overflow. | Zero, negative, excessive, and overflowing values are rejected. |
| TTL-005 | P0 | `expire_at` must be an absolute timestamp with a UTC offset and must be later than the commit-time clock used by the engine. | Past, offset-free, and overflowing timestamps are rejected. |
| TTL-006 | P0 | `ANY` must require a non-null `max_ttl`; `max_ttl` must be greater than or equal to a non-null `default_ttl`. | Unsafe or contradictory policies are rejected during collection creation. |
| TTL-007 | P0 | The effective expiration must be calculated at commit and stored as an absolute UTC timestamp in the authoritative document version. | Restart, recovery, or compaction does not restart or extend a TTL. |
| TTL-008 | P0 | A document becomes invisible when `effective_now >= expire_at`. | Boundary tests prove the document is absent at the exact visibility boundary. |
| TTL-009 | P0 | Expiration must be enforced during primary lookup, primary resolution of secondary candidates, projection, and predicate evaluation. | An expired document is never returned by key, filter, residual predicate, or custom predicate paths. |
| TTL-010 | P0 | Physical expiration cleanup may be asynchronous, but logical invisibility may not wait for cleanup. | Pausing cleanup does not cause expired documents to appear in results. |
| TTL-011 | P0 | Expiration cleanup must remove obsolete primary entries, secondary postings, and record bytes through the normal tombstone/compaction process. | After compaction, expired data no longer contributes to live record or live posting counts. |
| TTL-012 | P0 | Replacing a document creates a new version and recalculates expiration from that write's explicit expiration or the current collection default. | Replacing a document without an explicit expiration applies the default in effect at replacement time. |
| TTL-013 | P0 | Changing a collection expiration policy must affect only document versions committed after the change. | Existing versions retain their stored absolute expiration until replaced or explicitly rewritten. |
| TTL-014 | P0 | A document may not request “no expiration” as an override in P0. | A collection default can be bypassed only by a future explicitly designed policy, not by zero or sentinel TTL values. |
| TTL-015 | P0 | A process-local backward wall-clock adjustment must not make a document that has already been observed expired become visible again. | Clock-rollback tests preserve monotonic expiration visibility during one server process lifetime. |
| TTL-016 | P0 | Batch writes must evaluate expiration per item using that item's commit time and policy validation. | Partial batch failures report expiration errors per item without corrupting successful items. |
| TTL-017 | P0 | The collection expiration policy must have its own monotonically increasing configuration version. | YAML and gRPC updates use optimistic concurrency and document commits record the policy version used for diagnosis. |

### 9.3 Canonical Record Encoding V1

V1 records use a pointer-free little-endian binary layout designed for selective mmap access:

```text
record header
  -> null bitmap
  -> field directory
  -> fixed-width field area
  -> variable-width field area
  -> record checksum
```

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| ENC-001 | P0 | Every record must contain total length, encoding version, document ID, document version, commit sequence, schema version, flags, effective expiration, section offsets/lengths, and a checksum. | A reader can validate and reject a record before exposing any typed field view. |
| ENC-002 | P0 | The field directory must use stable schema field IDs and provide type, cardinality, flags, offset, and length for each value. | Projection locates requested fields without parsing preceding variable-width fields. |
| ENC-003 | P0 | `STRING` uses exact UTF-8 bytes; `INT64` uses signed 64-bit; `FLOAT64` uses canonical IEEE-754 bits; `DECIMAL` uses a fixed-scale signed 128-bit integer; `DATE` uses signed 32-bit epoch days; `TIMESTAMP` uses signed 64-bit UTC microseconds; `BOOLEAN` uses a canonical byte/bit; and `BYTES` remains uninterpreted. | Cross-platform fixtures decode identically on Windows x64 and Linux x64. |
| ENC-004 | P0 | Fixed-width arrays must store an element count followed by contiguous canonical elements. | Array order and duplicates round-trip without per-element heap objects. |
| ENC-005 | P0 | Variable-width arrays must store an element count, bounded relative offsets, and concatenated element bytes. | Individual elements and the complete array can be bounds-checked without scanning unrelated records. |
| ENC-006 | P0 | Missing nullable fields normalize to null; missing non-nullable fields fail validation; null arrays remain distinct from empty arrays; null array elements remain invalid. | JSON, typed gRPC, stored records, predicates, and indexes use identical semantics. |
| ENC-007 | P0 | The record representation and sortable index representation may differ but must have deterministic conversion rules. | Numeric/date/timestamp range ordering matches the logical values exactly. |
| ENC-008 | P0 | Record readers must validate offsets, lengths, field count, schema compatibility, UTF-8, array counts, and checksum with checked arithmetic. | Corrupt and fuzzed records fail closed without panic or out-of-bounds access. |

## 10. Primary record store and primary index

### 10.1 Logical model

Each collection has one logical primary index:

```text
PrimaryKey -> DocumentId -> Current RecordRef
```

`RecordRef` identifies at least:

- Segment ID
- Record offset
- Record length
- Schema version
- Document version
- Commit sequence
- Tombstone state

The implementation may encode the two mappings separately when that improves lookup efficiency, but they are one logical authoritative index.

### 10.2 Requirements

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| PRI-001 | P0 | Every collection must have exactly one primary index created with the collection. | A collection cannot become ready without a valid primary index. |
| PRI-002 | P0 | The primary index must enforce key uniqueness. | Concurrent puts for the same new key result in one current document identity and ordered versions. |
| PRI-003 | P0 | A document ID must remain stable for the life of a key, including replacements. | Secondary postings do not need to change when only non-indexed fields change. |
| PRI-004 | P0 | A deleted key's document ID must not be reused in P0. | Stale postings can never resolve to a different future document. |
| PRI-005 | P0 | Point lookup must be supported without decoding unrelated keys or records. | Tests demonstrate bounded lookup work as collection size grows. |
| PRI-006 | P0 | Primary-index records must be mmap-readable and independently checksummed by bounded block or page. | Startup does not reconstruct a heap hash map containing all keys. |
| PRI-007 | P0 | A key comparison must use canonical encoded bytes. | YAML/platform locale and host endianness cannot affect identity. |
| PRI-008 | P0 | Every resolved record must be checked against its document ID, key fingerprint, version, and visibility sequence. | Corrupt or stale references fail closed rather than returning the wrong document. |
| PRI-009 | P0 | The primary record reference must expose the current version's effective expiration without decoding the complete document payload. | Point lookup and secondary candidate validation can reject expired records before loading declared fields. |
| PRI-010 | P0 | The V1 primary-key dictionary must use immutable mmap-native open-addressed hash segments with collision-safe full-key verification. | Point lookup compares canonical key bytes before returning a document ID and does not depend on hash uniqueness. |
| PRI-011 | P0 | The V1 document-ID table must use a dense mmap-native array of fixed-size current-record references and visibility metadata. | Document-ID resolution is direct and does not require a tree or heap hash lookup. |
| PRI-012 | P0 | Mutable primary changes must use a bounded mmap-backed hash/delta structure that is sealed and rebuilt before its load factor or probe bound is exceeded. | Writes receive backpressure rather than allowing unbounded probes or heap growth. |

## 11. Secondary index requirements

### 11.1 Reverse-lookup model

Secondary indexes map normalized field values to primary-index identities:

```text
IndexedValue -> [DocumentId, ...]
                         |
                         v
                  Primary index
                         |
                         v
                 Current RecordRef
```

A secondary index never stores an independent authoritative copy of the complete document. Query execution must resolve each candidate document ID through the primary index before returning or evaluating the current record.

### 11.2 Index behavior

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| IDX-001 | P0 | A secondary index must be created for each field with a non-null `index` descriptor. | Collection readiness includes all declared indexes. |
| IDX-002 | P0 | `STRING` indexes must support exact equality. | Matching uses canonical UTF-8 bytes and is locale-independent. |
| IDX-003 | P0 | `NUMERIC` indexes must support equality and inclusive/exclusive ranges. | Cross-boundary tests pass for every compatible numeric storage type. |
| IDX-004 | P0 | `DATE` and `TIMESTAMP` indexes must support equality and inclusive/exclusive ranges. | Normalized chronological ordering matches query ordering. |
| IDX-005 | P0 | Null values must not appear in normal value postings. | `IS NULL` may use a separate null bitmap; equality/range scans never match null accidentally. |
| IDX-006 | P0 | Index postings must contain document IDs, not physical record offsets. | Compaction can move records without rewriting unchanged secondary postings. |
| IDX-007 | P0 | Every candidate must be validated against primary-index visibility before use. | Stale, deleted, replaced, or future-version postings cannot leak into results. |
| IDX-008 | P0 | Updating an indexed value must make the old value invisible and the new value visible at one commit sequence. | Concurrent reference-model tests never observe both versions as current. |
| IDX-009 | P0 | Secondary index segments must be directly queryable through read-only mmap. | Opening an index does not deserialize all terms or postings to heap structures. |
| IDX-010 | P0 | Secondary indexes must be rebuildable from authoritative stored records. | Deleting an index's files and invoking recovery rebuild produces equivalent query results. |
| IDX-011 | P0 | Index blocks and dictionaries must include checksums and bounds metadata. | Truncated, corrupted, and malicious offsets fail safely. |
| IDX-012 | P0 | Query explain output must identify every index used and candidate count produced. | Tests can prove an index was used rather than a full scan. |
| IDX-013 | P0 | Equality postings must use a versioned adaptive representation: inline sorted IDs for very small postings, delta-encoded sorted IDs for sparse postings, and Roaring-style or dense bitmaps for denser postings. | The representation is selected during sealing/compaction and remains transparent to query semantics. |
| IDX-014 | P0 | Range indexes must use sorted immutable `(sortable_value, document_id)` runs. | Range scans seek to inclusive/exclusive bounds without decoding earlier entries. |
| IDX-015 | P0 | Expired document postings may remain physically until cleanup but must be rejected through primary-index expiration validation. | Delayed cleanup never creates expired query results. |
| IDX-016 | P0 | An indexed array must index each distinct normalized element as a reverse lookup to the document ID. | Duplicate elements in one array create at most one posting for that document and value. |
| IDX-017 | P0 | Equality against an indexed array means “any array element equals the query value.” | `tags EQ "rust"` matches a document containing `"rust"` anywhere in `tags`. |
| IDX-018 | P0 | A range predicate against an indexed numeric, date, or timestamp array means “any array element satisfies the range.” | A document appears once even when several elements satisfy the range. |
| IDX-019 | P0 | Exact whole-array equality, array ordering queries, and positional element queries are out of scope for P0 indexes. | Unsupported operators are rejected rather than silently treated as membership queries. |
| IDX-020 | P0 | Negation of an array membership/range clause applies to the clause result for the whole document. | `NOT(tags EQ "rust")` matches only documents for which no tag equals `"rust"`, subject to normal null semantics. |
| IDX-021 | P0 | The V1 exact-string dictionary must use an mmap-native hash dictionary over canonical UTF-8 term bytes. | Equality lookup verifies complete term bytes and does not depend on a fingerprint alone. |
| IDX-022 | P0 | Mutable secondary indexes must record bounded mmap-backed additions and removals; query execution combines immutable postings with those deltas and validates candidates through the primary index. | Replacements and deletes are logically visible without rewriting published index segments in place. |

## 12. Query and predicate requirements

### 12.1 P0 query operations

The structured gRPC query model must support:

- Equality: `EQ`
- Numeric/date/timestamp comparisons: `LT`, `LTE`, `GT`, `GTE`, `BETWEEN`
- Null checks: `IS_NULL`, `IS_NOT_NULL`
- Boolean composition: `AND`, `OR`, `NOT`
- Built-in residual expressions over declared fields
- Optional custom predicate invocation when the Phase 8 capability is enabled
- Projection
- Result limit and cursor

### 12.2 Execution order

```text
Validate query
  -> identify indexable clauses
  -> generate and combine document-ID candidates
  -> resolve candidates through the primary index
  -> load only required declared fields
  -> evaluate residual built-in predicate
  -> evaluate optional custom predicate when enabled
  -> project, limit, and return
```

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| QRY-001 | P0 | The engine must expose one transport-independent typed query AST. | gRPC decoding produces the same internal plan used by engine tests. |
| QRY-002 | P0 | Indexed predicates must be evaluated before residual or custom predicates. | Explain output shows candidate reduction before custom execution. |
| QRY-003 | P0 | `AND`, `OR`, and `NOT` results must match a full-scan reference evaluator. | Property tests cover nested expressions, nulls, deletes, and concurrent versions. |
| QRY-004 | P0 | Full collection scans must be disabled by default. | A query with no usable index returns `SCAN_NOT_ALLOWED` unless explicitly authorized and bounded. |
| QRY-005 | P0 | Each query must enforce limits on AST nodes, nesting, candidate count, loaded bytes, result count, duration, and working memory. | Adversarial queries terminate with stable resource errors. |
| QRY-006 | P0 | Projection may request any declared field, the primary key, and allowed engine metadata. | Array projections preserve stored order and duplicates. |
| QRY-007 | P0 | Cursor pagination must bind the cursor to collection ID, schema version, query fingerprint, ordering key, and continuation position. | A cursor cannot be reused for a different query or collection; P0 pagination is best-effort under concurrent mutations and does not retain a historical MVCC snapshot. |
| QRY-008 | P0 | Query results must not contain duplicate documents even when multiple clauses produce the same document ID. | Bitmap/list union and residual paths deduplicate correctly. |
| QRY-009 | P0 | Query cancellation must promptly release read views, mapped-file references, predicate instances, and buffers. | Cancellation stress tests show bounded retained resources. |
| QRY-010 | P0 | Expiration filtering must occur before field loading and residual/custom predicate execution whenever the primary reference contains sufficient expiration metadata. | Expired candidates do not consume document decoding or custom-function budgets. |
| QRY-011 | P0 | Built-in and custom predicates must receive an array as one typed field value, not as synthetic repeated documents. | Predicate results preserve document-level semantics and cannot duplicate output rows. |
| QRY-012 | P0 | When no explicit supported ordering is requested, single-server results must use `document_id ASC` as the deterministic default order. | Repeated execution over an unchanged dataset returns the same order. |
| QRY-013 | P1 | Clustered default ordering must extend the key to `(partition_id ASC, document_id ASC)`. | Distributed merge produces the same order independent of response arrival order. |
| QRY-014 | P0 | A cursor must encode or authenticate collection ID, schema version, query fingerprint, ordering key, and last continuation value. | Tampering, cross-query reuse, and cross-collection reuse fail with `CURSOR_INVALID`. |
| QRY-015 | P0 | Best-effort pagination must not duplicate or omit documents when the underlying dataset is unchanged. | Cursor conformance tests cover page boundaries, empty pages, exact limits, and invalid cursors. |

### 12.3 Correlated multi-query execution

Client drivers must allow an application to submit multiple independent queries through one gRPC call. Each logical query carries a caller-supplied `query_id`. The server validates the complete batch, schedules eligible queries concurrently, and returns every result or error with the same `query_id`.

The P0 wire shape is logically:

```text
ExecuteQueryBatch(MultiQueryRequest) -> stream MultiQueryResponse

MultiQueryRequest {
  batch_id
  queries [
    {
      query_id
      query
      optional_deadline
    }
  ]
}

MultiQueryResponse {
  batch_id
  query_id
  chunk_sequence
  oneof {
    result_chunk
    query_error
    query_complete
  }
}
```

Responses may arrive in a different order from requests. A small query must be able to complete before an unrelated slow query. The driver may collect the stream into a map keyed by `query_id`, expose one future/stream per query, or provide both APIs.

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| MQRY-001 | P0 | `ExecuteQueryBatch` must accept multiple independent queries in one gRPC request and return a server stream of correlated response envelopes. | One network call executes at least two queries and every response contains the originating `batch_id` and `query_id`. |
| MQRY-002 | P0 | `query_id` must be a caller-defined opaque identifier, unique within one batch and bounded to 1–128 UTF-8 bytes. | Missing, duplicate, empty, and oversized identifiers are rejected before query execution. |
| MQRY-003 | P0 | `batch_id` must identify one submitted batch and be echoed on every response. | A driver can distinguish responses after reconnecting or multiplexing calls. |
| MQRY-004 | P0 | Valid queries within a batch must be eligible for parallel execution because they are semantically independent. | A synchronization test proves two blocking test queries overlap rather than execute serially. |
| MQRY-005 | P0 | Parallelism must be bounded by server, caller, collection, and batch admission limits. | Submitting many queries cannot create one unbounded task, thread, buffer, or pinned read view per requested item. |
| MQRY-006 | P0 | The scheduler must provide fairness between batches and ordinary single-query traffic. | A large batch cannot indefinitely starve unrelated requests or maintenance work. |
| MQRY-007 | P0 | Response order across query IDs is unspecified; result-chunk order within one query must be defined by `chunk_sequence`. | Drivers reconstruct each query independently when response envelopes are interleaved. |
| MQRY-008 | P0 | A query failure must be returned as a per-query error and must not cancel successful sibling queries by default. | One invalid or resource-limited query fails while other valid queries complete. |
| MQRY-009 | P0 | A batch-level protocol or authentication failure may reject the whole batch before any query begins. | The API distinguishes batch rejection from per-query failure. |
| MQRY-010 | P0 | Each query must have its own query plan, read view, cursor, resource budget, deadline, result status, and execution statistics. | Queries do not share accidental transactional or historical snapshot semantics. |
| MQRY-011 | P0 | The batch API must not imply atomicity, a common read view, ordering, or dependency between queries. | Documentation and conformance tests treat the queries as independent operations. |
| MQRY-012 | P0 | Cancelling the gRPC call must cancel all unfinished queries and promptly release their read views, buffers, predicate instances, and scheduler permits. | Cancellation stress tests show no continuing background query work or unbounded retained resources. |
| MQRY-013 | P0 | Backpressure from a slow client must propagate to result production without buffering all query results in server memory. | A slow receiver stays within configured response-buffer limits. |
| MQRY-014 | P0 | The server must cap query count, total request bytes, total response bytes, concurrent result streams, total candidate work, and aggregate wall time for a batch. | Adversarial batches fail predictably with per-query or batch resource errors. |
| MQRY-015 | P0 | Query identifiers must never be used as unbounded metric labels or copied into unrestricted logs. | Metrics remain bounded and logs follow identifier length/redaction policy. |
| MQRY-016 | P0 | A read-only batch may be retried by a driver, but `query_id` is correlation metadata rather than an exactly-once execution guarantee. | Retry documentation states that a query may execute again; `(batch_id, query_id, chunk_sequence)` permits response deduplication. |
| MQRY-017 | P0 | Official drivers must expose a correlated batch-query API rather than requiring applications to consume raw gRPC envelopes. | Driver conformance tests map every completion and error to the correct caller query ID. |
| MQRY-018 | P0 | Single-query and batch-query execution must use the same planner and engine path after admission. | Equivalent requests return equivalent documents, errors, cursors, and explain statistics. |

### 12.4 Clustered scatter/gather and reduce

In cluster mode, the server accepting the gRPC call acts as the batch coordinator or forwards coordination to an eligible node. Each logical query is planned independently. When a query spans partitions, the coordinator performs bounded scatter/gather:

```text
External (batch_id, query_id)
  -> plan and prune target partitions
  -> map: execute partition-local index/query work in parallel
  -> gather: receive bounded result chunks and execution metadata
  -> reduce: merge, deduplicate, globally order, and apply limit/cursor rules
  -> return envelopes with the original (batch_id, query_id)
```

“Reduce” means combining partition-local query results into the same logical result that a single server would return. P0 query semantics require union/deduplication and, where applicable, global ordering and limits. Future aggregations may add versioned partial-state reducers but are not part of the core-engine P0.

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| DISTQ-001 | P1 | A coordinator must preserve the external `batch_id` and `query_id` while assigning collision-safe internal partition-subquery and attempt identities. | Interleaved results from multiple queries and partitions are correlated without exposing physical node identities as the logical query ID. |
| DISTQ-002 | P1 | The planner must prune partitions when a key or future partition-key constraint identifies a subset. | A point-routable query is not broadcast to every server. |
| DISTQ-003 | P1 | Required partition subqueries must be dispatched concurrently with bounded fan-out. | Latency is governed by the slowest required partition rather than the sum of serial partition latencies, within configured concurrency. |
| DISTQ-004 | P1 | Nested parallelism across batch queries and their partition subqueries must share global admission control. | A batch of `N` queries across `P` partitions cannot create unbounded `N × P` tasks, connections, buffers, or memory use. |
| DISTQ-005 | P1 | Partition-local map execution must use the same mmap-native indexes, visibility checks, predicates, projections, and resource limits as single-server execution. | Local and distributed reference results match for the same partition contents. |
| DISTQ-006 | P1 | The reducer must merge partition results without materializing every result in heap when a streaming or bounded top-k merge is possible. | Large scatter/gather queries respect coordinator memory limits and backpressure. |
| DISTQ-007 | P1 | The reducer must deduplicate by logical document identity `(collection_id, partition_id, document_id)` and never by physical record offset. | Retries, replica responses, or topology movement cannot create duplicate returned documents. |
| DISTQ-008 | P1 | Global ordering, limit, and cursor semantics must match the documented single-server query semantics. | Distributed and single-server reference executions return the same ordered page for a stable dataset. |
| DISTQ-009 | P1 | A logical query must carry a topology epoch and explicit consistency level through planning, partition execution, and reduction. | Stale routing or ownership changes cause a bounded retry or an explicit error, never silent omission. |
| DISTQ-010 | P1 | By default, failure or timeout of any required partition must fail that logical query while leaving sibling batch queries independent. | The server never labels an incomplete result as complete. |
| DISTQ-011 | P1 | Partial results may be supported only through an explicit request policy and must return `complete: false`, missing partition identities, observed topology epoch, and per-partition errors. | Clients can reliably distinguish complete, partial, and failed results. |
| DISTQ-012 | P1 | Strong/read-your-writes queries must not silently fall back to stale replicas during a partition. | CAP behavior follows the requested consistency contract and returns a clear unavailable/consistency error when necessary. |
| DISTQ-013 | P1 | Availability-oriented replica reads must be explicitly requested or configured and must report version/freshness metadata. | A client can detect that a result may be stale. |
| DISTQ-014 | P1 | Coordinator retries must be bounded, idempotent for reads, topology-aware, and deduplicated by internal attempt/chunk identity. | A retry does not duplicate final documents or response chunks. |
| DISTQ-015 | P1 | Cancellation and deadlines must propagate from the client stream through the coordinator to all partition subqueries. | Timed-out queries stop consuming remote CPU, mappings, buffers, and network bandwidth promptly. |
| DISTQ-016 | P1 | Backpressure must propagate across client, coordinator, and partition streams. | A slow client cannot cause unbounded buffering on coordinators or partition owners. |
| DISTQ-017 | P1 | A coordinator failure may require the driver to retry the affected read-only queries; the protocol must expose enough identity and sequence metadata to discard duplicate chunks. | Failover tests recover or fail explicitly without mixing results from different attempts. |
| DISTQ-018 | P1 | Distributed explain/diagnostics must report target partitions, participating nodes, topology epoch, map timing, rows/candidates per partition, retries, reduce timing, completeness, and consistency level. | Operators can identify skew, a slow partition, excess fan-out, and incomplete results. |

## 13. Custom predicate requirements

Custom code will use WebAssembly. Arbitrary native dynamic libraries are prohibited.

The initial stable logical interface is:

```text
predicate(document_fields, query_arguments) -> boolean
```

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| FUNC-001 | P1 | The engine must provide a versioned custom predicate ABI independent of the guest source language. | At least two guest languages can produce a conforming module in tests. |
| FUNC-002 | P1 | A predicate registration must declare its name, semantic version, SHA-256 digest, ABI version, input fields, argument schema, and resource policy. | Registration fails if imports, exports, types, or declared fields do not match. |
| FUNC-003 | P1 | Only fields explicitly declared at registration may be supplied to a predicate. | A predicate cannot inspect undeclared fields or raw mapped memory; declared arrays are supplied as bounded typed arrays. |
| FUNC-004 | P1 | Custom predicates run only after indexed candidate generation unless an administrator explicitly allows a bounded scan. | Default queries without an indexable clause are rejected before guest code runs. |
| FUNC-005 | P1 | The runtime must deny filesystem, network, clock, randomness, environment, process, and unrestricted host-memory access. | Modules importing these capabilities are rejected. |
| FUNC-006 | P1 | Every invocation must have fuel/instruction, wall-time, linear-memory, stack, output, and candidate-count limits. | Infinite loops and memory-growth modules terminate without destabilizing other requests. |
| FUNC-007 | P1 | Predicate code is immutable and version-pinned by each query. | Re-registering a name requires a new version; in-flight queries continue with their pinned version. |
| FUNC-008 | P1 | A guest trap fails the query by default with a stable safe error. | Internal paths, document contents, and runtime stack details are not returned to clients. |
| FUNC-009 | P1 | Compiled modules may be cached, but cache size and instance concurrency must be bounded. | Loading many functions cannot exhaust server memory. |
| FUNC-010 | P1 | Function execution metrics must include invocation count, candidate count, duration, fuel used, traps, timeouts, and rejected modules. | Metrics are labeled with bounded collection/function identifiers. |
| FUNC-011 | P1 | The ABI should support future batch-oriented predicates without invalidating the row-oriented V1 ABI. | A future ABI version can process columns or batches explicitly. |
| FUNC-012 | P1 | The function administration service must provide `RegisterFunction`, `GetFunction`, `ListFunctions`, and `DeleteFunction`. | Function versions have explicit lifecycle, authorization hooks, and stable discovery through generated clients. |

## 14. Mmap-native storage requirements

### 14.1 Definition

For this project, **mmap-native** means:

- The canonical persistent representation is a file format designed for direct mapped access.
- Lookups operate on mapped byte ranges using checked offsets and lengths.
- Published data is not copied into an equivalent heap-resident tree, hash map, or object graph at startup.
- Persistent mutable state uses append-only mapped files or mapped mutable delta segments and becomes immutable when sealed.
- Compaction creates new files and atomically publishes a new manifest; it never rewrites a published mapped segment in place.

`mmap` uses virtual address space and the operating-system page cache. It does not mean that data consumes no RAM.

### 14.2 Required mapped structures

The following must be mmap-native:

1. Collection catalog snapshot and manifest
2. Document record segments
3. Primary-key dictionary/index
4. Document-ID-to-record-reference index
5. String dictionaries
6. Equality postings
7. Numeric/date/timestamp range runs
8. Null bitmaps, tombstones, and visibility/version tables
9. Write-ahead or recovery log
10. Mutable index/data delta segments
11. Registered WebAssembly module bytes and metadata when the Phase 8 capability is enabled
12. Effective-expiration metadata and expiration-cleanup state

### 14.3 Requirements

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| MMAP-001 | P0 | All structures listed in section 14.2 must have versioned mapped-file formats. | A format inventory identifies magic, version, byte order, alignment, and compatibility policy for each file kind. |
| MMAP-002 | P0 | Published segments must be mapped read-only. | No code path writes through a published segment mapping. |
| MMAP-003 | P0 | Mutable mapped structures must be single-writer and append-only or copy-on-write. | A torn or partial final record is detected and ignored/recovered after restart. |
| MMAP-004 | P0 | All integer encoding must declare byte order; P0 uses little-endian disk encoding. | Files are decoded consistently regardless of host assumptions. |
| MMAP-005 | P0 | Every file must contain magic bytes, format version, file kind, collection ID, schema version, creation sequence, lengths, and checksums. | Wrong-kind, wrong-collection, truncated, and corrupted files fail before publication. |
| MMAP-006 | P0 | All mapped reads must use checked arithmetic and bounds validation. | Fuzzing cannot produce an out-of-bounds read, panic loop, or undefined behavior. |
| MMAP-007 | P0 | Unsafe mapping and byte-casting code must be isolated in one reviewed storage boundary. | Other crates receive safe typed readers or validated slices only. |
| MMAP-008 | P0 | Mapping lifetime must hold an owned file handle and prevent truncation/deletion while readers exist. | Concurrent compaction and long reads cannot invalidate mapped pages. |
| MMAP-009 | P0 | Startup must map the last valid catalog/manifest and replay only unsealed committed deltas. | Restart does not scan and decode every immutable document or index entry. |
| MMAP-010 | P0 | Commit visibility must follow complete mutation-frame append and atomic record/index delta publication. | A running server never exposes a partial document/index mutation; restart recovers a valid persisted prefix that may be earlier than the acknowledged sequence. |
| MMAP-011 | P0 | V1 must use `CACHE_ASYNC` durability by default and must not perform a per-write `fsync` or equivalent durable flush before acknowledgement. | Write acknowledgement reports `CACHE_ASYNC`; documentation states that a recent acknowledged suffix may be lost after process, host, or power failure. |
| MMAP-012 | P0 | Mapped files must never be externally modified while mapped. | The server detects replacement/tampering where possible and documents exclusive ownership of its data directory. |
| MMAP-013 | P0 | Compaction must create new data and index segments, validate them, atomically swap the manifest, and retire old mappings after pinned read views release them. | Readers use safe complete mappings and never access an unmapped or partially published file set. |
| MMAP-014 | P0 | The engine must report mapped virtual bytes, resident bytes, heap bytes, mapped bytes by structure, page faults where supported, and compaction I/O. | Operators can distinguish file size, virtual mapping size, and physical memory pressure. |
| MMAP-015 | P0 | Runtime heap caches and scratch buffers must be bounded by configuration and observable. | Query traffic cannot grow a hidden unbounded heap copy of keys or postings. |
| MMAP-016 | P0 | The engine must support data sets larger than its configured heap budget. | The acceptance workload queries successfully while canonical records and indexes remain mmap-backed. |
| MMAP-017 | P1 | The engine should support prewarming selected primary and secondary index regions. | Warmup is cancellable, rate-limited, and observable. |
| MMAP-018 | P0 | A background flusher must advance and report a durable sequence independently of the visible acknowledged sequence. | Operators can observe the potential acknowledged-data loss window and flush failures. |
| MMAP-019 | P1 | A later durability milestone may add `SYNC` with bounded group commit without changing logical record/index atomicity or the V1 file identities. | The future mode survives its documented crash boundary while preserving the fast `CACHE_ASYNC` mode. |

### 14.4 Storage Format V1 decisions

V1 adopts the recommended simple portable format direction:

- Pointer-free little-endian encoding
- Fixed common file headers
- Relative 64-bit offsets
- Immutable published segments
- Length-prefixed variable-width sections
- Bounded block checksums plus a whole-file digest in the manifest
- No record or posting compression unless required by the selected posting representation
- No native at-rest encryption inside V1 files
- Copy-on-write, generation-numbered manifests
- Platform-independent file identities and logical encodings

The common V1 file header is 64 bytes:

| Offset | Size | Field |
|---:|---:|---|
| 0 | 8 | File magic |
| 8 | 2 | File kind |
| 10 | 2 | Format major |
| 12 | 2 | Format minor |
| 14 | 2 | Common header length |
| 16 | 16 | Collection ID |
| 32 | 4 | Partition ID (`0` in single-server P0) |
| 36 | 4 | Schema version |
| 40 | 8 | Creation/manifest sequence |
| 48 | 8 | Declared complete file length |
| 56 | 4 | Required/optional feature flags |
| 60 | 4 | CRC32C of the common header |

V1 uses 8-byte section alignment, CRC32C for bounded headers/blocks, and SHA-256 whole-file digests stored in the manifest. File-kind-specific headers and section directories follow the common header.

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| FMT-001 | P0 | Catalog, manifest, record, primary-index, dictionary, posting, range, null/visibility, recovery-log, mutable-delta, and function files must each have an explicit V1 layout specification before implementation. | The specification declares magic, kind, version, header, sections, alignment, offsets, checksums, footer, and compatibility for every file kind. |
| FMT-002 | P0 | V1 files must not persist `usize`, raw pointers, Rust enum/struct memory layouts, compiler padding, file descriptors, or node-local paths as logical data. | Cross-platform fixture tests prove identical interpretation independent of process address and host ABI. |
| FMT-003 | P0 | File publication must use a validated temporary file and a generation-numbered manifest replacement in the same data directory/filesystem. | Recovery selects either the old or new complete generation and never a partial mix. |
| FMT-004 | P0 | Unknown major versions and unknown required feature flags must be rejected; compatible minor versions and explicitly optional flags may be accepted. | Compatibility tests fail closed for unsupported required behavior. |
| FMT-005 | P0 | V1 must prioritize format clarity and zero/low-copy mapped access over early compression or space micro-optimization. | The first implementation can be inspected, fuzzed, and migrated without hidden codec dependencies. |
| FMT-006 | P0 | Before the first primary-index file is published, Phase 1 must benchmark and freeze the hash algorithm/version, per-collection seed encoding, probing strategy, slot layout, maximum load factor, and maximum probe count. | The selected parameters are recorded in the V1 format specification and reproducible across platforms. |
| FMT-007 | P0 | Every file-kind specification must include at least one golden cross-platform fixture and malformed/truncated fixtures. | Windows x64 and Linux x64 readers produce identical logical values and safe failures. |

### 14.5 Sealing and compaction policy

Initial V1 policy:

- Mutable record/recovery segments target 256 MiB.
- Primary hash/delta load factor must remain at or below 70%.
- A mutable primary table must seal before 64 probes are required for any successful/unsuccessful lookup.
- Level-0 compaction is requested when a collection has more than eight sealed delta generations.
- Tombstone/expired-byte compaction is requested at 20% reclaimable bytes.
- One collection compaction and a bounded global number of compactions may run concurrently.
- Foreground writes receive backpressure when required sealing cannot acquire disk, mapping, or maintenance capacity.

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| CMP-001 | P0 | Sealing must be triggered by bytes, hash load factor, probe bound, recovery-log capacity, or explicit administration request. | No mutable structure exceeds its declared safe bound. |
| CMP-002 | P0 | Compaction scheduling must consider segment count, read amplification, tombstone/expiration ratio, disk headroom, I/O budget, and foreground latency. | Maintenance remains bounded and observable under continuous writes. |
| CMP-003 | P0 | Compaction CPU, read/write bandwidth, working memory, and concurrency must be configurable and globally admitted. | Multiple collections cannot start unbounded simultaneous compactions. |
| CMP-004 | P0 | The server must expose seal/compaction queued, running, completed, failed, bytes read/written/reclaimed, duration, and current generation. | Tests wait on explicit state and diagnose stalled maintenance. |
| CMP-005 | P0 | A supported administrative operation may request flush/seal or compaction but must return an operation ID and obey normal resource limits. | Administration cannot bypass disk headroom, mapping safety, or admission control. |

## 15. Consistency and concurrency

### 15.1 Fast cache commit protocol

P0 uses a logical commit boundary for correctness but does not promise database-style synchronous durability.

```text
validate and encode
  -> allocate document version and commit sequence
  -> append one complete checksummed mutation frame
  -> apply all record/primary/secondary delta entries under that sequence
  -> atomically publish the visible sequence
  -> acknowledge CACHE_ASYNC
  -> flush and seal in the background
```

The mutation frame must contain enough information to rebuild or discard its derived mutable indexes during recovery. Failure before visible-sequence publication returns an error and must not change query-visible state. Failure after publication may lose the acknowledged suffix after restart, which is acceptable for the V1 cache durability contract.

### 15.2 V1 read-view model

P0 does not retain historical MVCC versions for repeatable-read or database-style snapshot isolation. A query pins:

- One safe set of mapping handles
- The collection/schema identity
- A visible sequence used to reject uncommitted entries
- One read timestamp for TTL evaluation

The query provides `READ_COMMITTED_CACHE` semantics: every returned record must be a complete committed current record at the time it is resolved, but a long query may observe or omit concurrent mutations. Pagination is best-effort during concurrent writes. The engine must never return a wrong-key record, a half mutation, an expired record at its read time, or bytes from an invalid mapping.

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| CON-001 | P0 | Collection catalog operations must be serialized per collection name. | Concurrent creates cannot publish duplicate identities. |
| CON-002 | P0 | Document mutations must be linearizable within a single collection process. | Once a write succeeds, a later read on the same server sees it. |
| CON-003 | P0 | Primary and secondary index visibility must change at one logical commit sequence. | Reference-model tests never observe index drift at a completed operation boundary. |
| CON-004 | P0 | Readers must pin mapping-safe read views and visibility sequences without blocking for the full duration of compaction. | Long-running readers and compaction make progress safely without use-after-unmap. |
| CON-005 | P0 | Writes to different keys should proceed concurrently subject to the collection commit sequencer. | Throughput tests show no collection-wide exclusive lock around document encoding or predicate work. |
| CON-006 | P0 | Stale secondary postings may exist physically until compaction but must be filtered by the primary visibility check. | Deletes and replacements disappear logically before physical reclamation. |
| CON-007 | P0 | Expiration visibility must use the same read-view-safe primary resolution path as deletion and replacement visibility. | Concurrent reads, updates, expiration, and compaction never return invalid or expired records. |
| CON-008 | P0 | P0 must not promise historical MVCC, repeatable-read, or stable pagination across concurrent mutations. | Conformance tests and driver documentation expose `READ_COMMITTED_CACHE` semantics rather than implying a database snapshot. |

## 16. Recovery and integrity

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| REC-001 | P0 | The engine must recover automatically after a clean or unclean process restart. | Recovery selects a valid persisted prefix, rebuilds/discards incomplete deltas safely, and may lose a recent acknowledged `CACHE_ASYNC` suffix. |
| REC-002 | P0 | Incomplete segment, manifest, and catalog files must never be published. | Fault injection leaves temporary/orphan files that are safely ignored or reclaimed. |
| REC-003 | P0 | Secondary-index corruption must quarantine the affected index and support rebuild from records. | Key access remains available when safe; filtered queries return an explicit index-unavailable error until rebuild completes. |
| REC-004 | P0 | Primary-record or primary-index corruption must fail closed. | The engine never guesses a record reference or returns unverified bytes. |
| REC-005 | P0 | Recovery must be idempotent. | Repeated crashes during recovery converge without duplicating mutations. |
| REC-006 | P0 | File-format compatibility must be checked before a collection becomes ready. | Newer unsupported formats produce `FORMAT_VERSION_UNSUPPORTED`, not partial access. |
| REC-007 | P0 | Recovery must preserve stored absolute expiration timestamps and resume expiration cleanup. | Restart never resets TTL, and documents that expired while the server was stopped are invisible immediately after recovery. |

### 16.1 V1 failure policy

V1 prioritizes correct isolation and continued safe reads over preserving recent cache writes.

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| FAIL-001 | P0 | Disk-full or short-write failure before commit publication must reject the write and leave no query-visible mutation. | Existing committed reads continue when their mapped files remain valid. |
| FAIL-002 | P0 | A background flush failure must stop or backpressure new writes for the affected collection, expose degraded health, and preserve safe reads. | The server does not continue expanding an unknown persistence-loss window. |
| FAIL-003 | P0 | An incomplete or invalid recovery-log tail must be ignored or truncated to the last valid frame boundary. | Recovery never invents a mutation from partial bytes. |
| FAIL-004 | P0 | Secondary-index checksum failure must quarantine that index while preserving primary-key reads when authoritative records and primary structures remain valid. | The index can be rebuilt from records before filtered queries resume. |
| FAIL-005 | P0 | Primary-record, primary-index, or catalog corruption must fail the affected collection/server boundary closed. | The engine never guesses a key, document identity, or record reference. |
| FAIL-006 | P0 | Compaction failure before manifest publication must leave the old generation active and treat new output as reclaimable orphan files. | Restart continues from the old valid manifest. |
| FAIL-007 | P0 | Manifest publication must retain a previous valid generation and reject partial, invalid, or missing referenced files. | Recovery selects the highest fully valid generation only. |
| FAIL-008 | P0 | Failure to delete a retired mapped file must move it to pending-reclamation state and retry after readers release mappings. | Read correctness and active mappings remain unaffected. |
| FAIL-009 | P0 | Mmap, address-space, permission, or open-file exhaustion must return a stable resource/storage error and isolate the smallest safe collection/server boundary. | The process does not return unverified data or enter an uncontrolled allocation loop. |
| FAIL-010 | P0 | The engine must reserve configurable disk headroom for manifest/recovery work and reject new writes before complete exhaustion. | Low-disk tests retain enough capacity to stop safely and recover. |
| FAIL-011 | P0 | Fault injection must cover mutation append, checksum/footer, delta application, visible-sequence publication, background flush, segment seal, manifest replacement, and old-file retirement. | Every injected crash recovers to a valid persisted prefix consistent with the cache durability contract. |

## 17. Security and resource controls

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| SEC-001 | P0 | All gRPC inputs must be size-bounded and schema-validated before engine execution. | Malformed and oversized Protobuf requests fail safely. |
| SEC-002 | P0 | Collection identity must be checked on every operation. | A document ID or cursor from one collection cannot access another. |
| SEC-003 | P0 | External errors must not expose filesystem paths, mmap offsets, stack traces, or document values. | Negative tests inspect every stable error path. |
| SEC-004 | P0 | Data-directory paths must be derived from engine-generated collection IDs, not raw collection names. | Path traversal and filesystem normalization tests pass. |
| SEC-005 | P0 | YAML and mapped-file parsers must be fuzzed. | CI contains maintained fuzz targets for descriptors, manifests, records, and every index file kind. |
| SEC-006 | P0 | Unsafe Rust must be minimized, documented, and reviewed. | Each unsafe block states its invariant and is covered by focused tests. |
| SEC-007 | P1 | Custom predicates must comply with all controls in section 13. | Hostile modules cannot perform I/O, escape collection scope, or monopolize execution. |
| SEC-008 | P0 | Development mode must bind plaintext listeners to loopback by default. | Starting without explicit production security configuration never exposes plaintext remote access. |
| SEC-009 | P0 | Production mode must refuse remote data/admin listeners unless the required TLS and authentication configuration is present. | Negative startup tests fail closed for missing or invalid production credentials. |
| SEC-010 | P0 | Data directories, manifests, recovery logs, and function files must be created with restrictive platform-appropriate permissions. | Another unprivileged local user cannot read or change engine files under the documented threat model. |

Authentication, authorization, and transport TLS are server/API-layer requirements that will be specified separately. The engine interfaces must carry an authenticated caller context and must not assume all callers are trusted.

### 17.1 Initial resource configuration

The following are V1 starting defaults. They are configurable downward/upward within documented hard bounds and may be revised using benchmark evidence without changing logical API semantics.

| Configuration | Initial default |
|---|---:|
| `max_grpc_message_bytes` | 8 MiB |
| `max_primary_key_bytes` | 4 KiB |
| `max_fields_per_schema` | 256 |
| `max_scalar_string_or_bytes` | 1 MiB |
| `max_array_elements` | 4,096 |
| `max_document_bytes` | 4 MiB |
| `max_bulk_inflight_documents` | 1,024 |
| `max_bulk_inflight_bytes` | 64 MiB |
| `max_query_ast_nodes` | 1,024 |
| `max_query_nesting` | 64 |
| `max_query_candidates` | 1,000,000 |
| `max_result_rows` | 10,000 |
| `max_result_bytes` | 64 MiB |
| `max_queries_per_batch` | 128 |
| `max_cursor_bytes` | 4 KiB |
| `mutable_segment_bytes` | 256 MiB |
| `recovery_log_segment_bytes` | 256 MiB |
| `disk_reserved_headroom` | Greater of two segment sizes or 5% of configured data capacity |

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| LIMIT-001 | P0 | All size, count, concurrency, candidate, result, and storage-maintenance limits must be declared in one versioned configuration model. | Effective configuration is visible through diagnostics with secrets redacted. |
| LIMIT-002 | P0 | Limits must be enforced before allocating or mapping resources proportional to rejected input. | Oversized-input tests remain within bounded heap and mapped growth. |
| LIMIT-003 | P0 | Server-, collection-, caller-, stream-, batch-, and query-level admission controls must compose without permitting quota bypass through batching. | Adversarial concurrency tests cannot exceed global configured permits. |
| LIMIT-004 | P0 | CPU-derived concurrency defaults must be bounded and explicitly reported; operators may override them within hard safety limits. | Different host sizes obtain reasonable defaults without creating unlimited tasks. |
| LIMIT-005 | P0 | Changes to initial defaults require benchmark and integration evidence and must be recorded in release notes when user-visible. | Configuration changes do not silently alter compatibility or safety. |

## 18. Observability

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| OBS-001 | P0 | Metrics must be available per collection without unbounded labels. | Collection labels use bounded IDs/names and document keys never become labels. |
| OBS-002 | P0 | The engine must report document count, live bytes, tombstone bytes, write rate, commit latency, expiration rate, expired-but-not-reclaimed bytes, cleanup backlog, and recovery state. | Metrics reconcile with admin diagnostics within a documented tolerance. |
| OBS-003 | P0 | Each index must report state, entries/postings, distinct terms where applicable, mapped bytes, resident estimate, build sequence, and corruption/rebuild state. | Operators can identify an unavailable or oversized index. |
| OBS-004 | P0 | Query metrics must separate planning, candidate generation, primary resolution, record loading, residual predicate, custom predicate, and serialization. | A slow query can be attributed to a stage. |
| OBS-005 | P0 | `EXPLAIN` must return selected indexes, estimated/actual candidates, residual/custom predicates, loaded fields, scan policy, read-view sequence, and read-consistency mode. | Acceptance tests assert planner behavior without parsing logs. |
| OBS-006 | P0 | Structured logs must include request ID, collection ID, operation, duration, result code, and safe storage/function context. | Sensitive field values and keys are excluded by default. |
| OBS-007 | P0 | Multi-query metrics must report batch size, admitted/running/completed/failed queries, queue time, parallelism, response bytes, cancellation, and backpressure without using query IDs as labels. | Operators can diagnose batching behavior without unbounded metric cardinality. |
| OBS-008 | P1 | Cluster-query metrics must report fan-out, partitions targeted/completed/failed, map/reduce duration, retries, partial results, and coordinator memory. | Operators can distinguish local query cost from distributed coordination cost. |

## 19. Performance requirements

Initial numbers are engineering gates, not public product claims.

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| PERF-001 | P0 | One server must load and query at least 1,000,000 documents with at least five indexed fields. | The standard benchmark completes with correctness checks enabled. |
| PERF-002 | P0 | Startup must not allocate heap proportional to all records or postings. | Heap growth is bounded primarily by configured caches and recovery deltas, not total immutable collection size. |
| PERF-003 | P0 | Primary-key lookup work must not scale linearly with document count. | Benchmarks and profiles show bounded index lookup rather than full scan. |
| PERF-004 | P0 | Selective indexed queries must load only candidate records and requested/predicate fields. | Explain counters prove unrelated documents and unrequested fields are not decoded. |
| PERF-005 | P0 | Continuous writes, sealing, and compaction must have configurable CPU, memory, and I/O budgets. | Maintenance cannot consume unbounded resources. |
| PERF-006 | P0 | Ten million randomized mutations must produce zero differences from the reference model. | The test covers inserts, replacements, deletes, nulls, and all P0 index types. |
| PERF-007 | P0 | Multi-query execution must be benchmarked against the same queries issued as independent gRPC calls. | Results report call overhead, throughput, per-query tail latency, fairness, and head-of-line blocking. |
| PERF-008 | P0 | One slow query in a batch must not delay serialization or delivery of completed sibling-query results. | A mixed fast/slow benchmark observes fast-query completion before the slow query finishes. |
| PERF-009 | P1 | Distributed query benchmarks must vary query count, partition fan-out, node count, skew, result size, coordinator placement, and one slow/unavailable partition. | Map/reduce scaling and tail-latency behavior are reproducible and documented. |

## 20. Stable error model

At minimum, the engine/API must distinguish:

```text
INVALID_ARGUMENT
INVALID_COLLECTION_NAME
COLLECTION_NOT_FOUND
COLLECTION_ALREADY_EXISTS
COLLECTION_NOT_READY
CONFIG_VERSION_CONFLICT
SERVER_NOT_READY
SERVER_SHUTTING_DOWN
DATA_DIRECTORY_LOCKED
INVALID_SCHEMA
INVALID_PRIMARY_KEY_TYPE
INVALID_EXPIRATION
SCHEMA_VIOLATION
FIELD_NOT_FOUND
FIELD_NOT_INDEXED
TYPE_MISMATCH
DOCUMENT_NOT_FOUND
CURSOR_INVALID
SCAN_NOT_ALLOWED
QUERY_RESOURCE_LIMIT
INVALID_BATCH
DUPLICATE_QUERY_ID
BATCH_RESOURCE_LIMIT
INVALID_BULK_STREAM
DUPLICATE_ITEM_ID
PARTIAL_RESULT
PARTITION_UNAVAILABLE
TOPOLOGY_CHANGED
CONSISTENCY_UNAVAILABLE
FUNCTION_NOT_FOUND
FUNCTION_INVALID
FUNCTION_TRAP
FUNCTION_RESOURCE_LIMIT
INDEX_UNAVAILABLE
DISK_FULL
STORAGE_IO
FLUSH_FAILED
CORRUPT_STORAGE
FORMAT_VERSION_UNSUPPORTED
RESOURCE_EXHAUSTED
DEADLINE_EXCEEDED
INTERNAL
```

Every external error must include:

- Stable code
- Safe human-readable message
- Retryable flag
- Request ID
- Collection ID when safe and known
- Optional operation ID

## 21. Future cluster compatibility

Partitioning is not active in P0, but the following compatibility requirements apply:

| ID | Priority | Requirement | Acceptance criteria |
|---|---:|---|---|
| CLU-001 | P1 | On-disk record and index headers must reserve a partition identity field. | P0 writes partition `0`; a future version can interpret non-zero partitions through a format upgrade. |
| CLU-002 | P1 | Internal document identity must be representable as `(collection_id, partition_id, document_id)`. | No public contract assumes document ID alone is globally unique. |
| CLU-003 | P1 | The schema descriptor must reserve an optional `partition_key` and ordered `subkey` definition. | P0 rejects non-null values as unsupported rather than ignoring them. |
| CLU-004 | P1 | gRPC requests must allow future routing metadata through additive Protobuf evolution. | P0 clients remain compatible when routing fields are later introduced. |
| CLU-005 | P2 | A future partition key may be the primary key or a separate declared scalar field. | The P0 encoding does not bake routing exclusively into the primary-key bytes. |
| CLU-006 | P1 | Cluster topology must identify partition owners and eligible replicas so coordinators can plan scatter/gather queries. | A coordinator can derive a complete target set for a topology epoch. |
| CLU-007 | P1 | Query routing and reduce logic must be shared by single-query and correlated multi-query calls. | Batching does not create a second distributed query engine. |

## 22. End-to-end acceptance scenarios

### Scenario A — YAML collection creation

1. Start the server with two valid collection definitions.
2. Verify both collections become ready with distinct IDs.
3. Restart with the same file.
4. Verify no duplicate files, IDs, or indexes are created.
5. Add an invalid third definition.
6. Verify startup/reconciliation reports the invalid definition without corrupting the existing catalog.

### Scenario B — gRPC collection creation

1. Create `products` with a string key and string, numeric, date, and timestamp indexes.
2. Repeat the request with the same idempotency key.
3. Verify both responses identify the same collection.
4. Retry with the same name and a changed field definition.
5. Verify a conflict and no catalog mutation.

### Scenario C — primary and reverse indexes

1. Insert a document with category `book` and price `10.00`.
2. Retrieve it through its primary key.
3. Query category `book` and resolve the secondary posting through the primary index.
4. Replace the document with category `game` and price `20.00`.
5. Verify `book` no longer returns it and `game` does.
6. Delete it and verify key, category, and price queries all exclude it.

### Scenario D — flat JSON and array fields

1. Define `tags` as an indexed `STRING` array and `ratings` as an indexed `NUMERIC` array.
2. Insert a flat JSON document containing duplicate tag values and several ratings.
3. Verify the complete arrays round-trip with their original order and duplicates.
4. Verify tag equality and numeric range queries return the document only once.
5. Insert empty arrays and verify they are retained but create no postings.
6. Submit nested objects, nested arrays, mixed-type arrays, and arrays containing null elements.
7. Verify each invalid document is rejected without creating records or postings.

### Scenario E — custom predicate (Phase 8)

1. Register a predicate that reads `price` and a declared array field and accepts a query argument.
2. Query using an indexed category plus the custom predicate.
3. Verify category candidates are generated first.
4. Verify only those candidates are passed to WebAssembly.
5. Run infinite-loop, memory-growth, invalid-import, and trap modules.
6. Verify each is rejected or terminated without affecting valid traffic.

### Scenario F — mmap restart and recovery

1. Load one million documents and seal all current segments.
2. Stop and restart the server.
3. Verify records and indexes are mapped rather than fully deserialized.
4. Verify point and filter results match the last valid persisted reference-model prefix.
5. Inject crashes during append, seal, manifest publication, and compaction.
6. Verify recovery returns a valid prefix of acknowledged commits and no partial segment is published.

### Scenario G — corruption

1. Corrupt a bounded block in a secondary index.
2. Verify the index is quarantined and never returns incorrect results.
3. Rebuild it from authoritative records.
4. Corrupt a primary record reference.
5. Verify reads fail closed with `CORRUPT_STORAGE`.

### Scenario H — collection and document TTL

1. Create a collection with `default_ttl: 24h`, `max_ttl: 7d`, and `document_override: SHORTEN_ONLY`.
2. Insert one document without an expiration and verify its effective expiration is approximately 24 hours after commit.
3. Insert a document with `ttl: 2h` and verify the shorter override.
4. Attempt `ttl: 48h` and verify rejection.
5. Replace the first document after changing the collection default and verify only the replacement receives the new policy.
6. Advance the test clock to the exact expiration boundary.
7. Verify expired documents are absent from key, index, residual, and custom-predicate queries before physical cleanup.
8. Restart the server and verify TTLs were not reset.
9. Run cleanup/compaction and verify expired records and postings are physically reclaimed.

### Scenario I — correlated parallel queries

1. Submit one batch containing several independent queries with unique query IDs.
2. Include fast, slow, empty-result, invalid, and resource-limited queries.
3. Verify eligible queries overlap in execution.
4. Verify fast results arrive before the slow query completes.
5. Verify every chunk, completion, and error maps to the correct query ID and chunk sequence.
6. Verify one failed query does not cancel successful siblings.
7. Apply client backpressure and verify server buffers remain bounded.
8. Cancel the gRPC stream and verify all unfinished query work stops.

### Scenario J — clustered scatter/gather

1. Distribute a collection across multiple partitions and servers.
2. Submit a correlated batch containing point-routable and multi-partition queries.
3. Verify point-routable queries target only the owning partition.
4. Verify multi-partition map work executes concurrently and reduce output matches a single-server reference dataset.
5. Verify global deduplication, ordering, limit, cursor, and query-ID correlation.
6. Move a partition during execution and verify bounded topology-aware retry or explicit failure.
7. Make one required partition unavailable and verify the affected query never reports an incomplete result as complete.
8. Verify sibling queries and ordinary traffic remain isolated from the failure.
9. Cancel the client request and verify cancellation propagates to all participating servers.

## 23. Definition of done for the core-engine milestone

The milestone is complete when:

1. All P0 requirements have automated tests or an explicitly approved exception.
2. YAML and gRPC create semantically identical collection definitions.
3. Multiple collections operate concurrently without identity or data leakage.
4. All declared scalar and array fields are stored, and indexed/non-indexed fields behave as specified.
5. Primary and secondary indexes remain consistent through ten million randomized mutations.
6. All canonical persistent data and index structures are mmap-native as defined in section 14.
7. Restart does not rebuild full heap-resident copies of immutable records or indexes.
8. Built-in residual predicates execute only after indexed candidate reduction and obey candidate/time/memory limits.
9. Corrupt and truncated file fuzz/negative tests fail safely.
10. The one-million-document reference benchmark and all end-to-end scenarios pass reproducibly.
11. Collection defaults and permitted document overrides produce stable absolute expirations that survive restart and are enforced identically through primary and secondary reads.
12. Correlated batches execute independent queries with bounded parallelism and return each result or error under the correct query ID without head-of-line blocking.
13. `CACHE_ASYNC` writes preserve live record/index atomicity, expose visible-versus-durable sequence lag, and recover to a safe persisted prefix without promising survival of the acknowledged suffix.
14. Pinned read views prevent use-after-unmap and invalid results without claiming historical MVCC or repeatable-read semantics.
15. Bulk ingestion loads the reference dataset with bounded memory, per-item correlation, backpressure, and the same mutation correctness as single puts.
16. Readiness, status, graceful shutdown, and data-directory locking integration tests pass on Windows x64 and Linux x64.

### 23.1 Definition of done for the clustered-query milestone

The later clustered-query milestone is complete when:

1. Topology-aware partition pruning and bounded scatter/gather work across multiple servers.
2. Nested batch and partition parallelism remains within global admission limits.
3. Distributed results match single-server reference results for the same stable data.
4. Global deduplication, ordering, limits, cursors, and query-ID correlation are correct.
5. Consistency level, topology epoch, completeness, missing partitions, and per-partition errors are explicit.
6. Retry, topology movement, coordinator failure, slow partition, unavailable partition, cancellation, and backpressure tests pass.
7. Incomplete distributed results are never reported as complete.

### 23.2 Definition of done for the Wasm predicate milestone

The later custom-predicate milestone is complete when:

1. The versioned row-oriented ABI and function lifecycle APIs are published.
2. Signed/approved modules are stored mmap-native and version-pinned.
3. Only declared fields and typed bounded arguments cross the guest boundary.
4. Filesystem, network, clock, randomness, environment, and process capabilities are denied.
5. Fuel, time, memory, stack, output, candidate, and concurrency limits terminate hostile modules safely.
6. Indexed candidate reduction occurs before guest execution by default.
7. Two guest-language fixtures, traps, infinite loops, memory growth, concurrency, restart, and load tests pass.

## 24. Decisions captured by this draft

This draft proposes the following decisions for implementation review:

1. Primary keys support `STRING`, `INT64`, and `BYTES`.
2. Every declared field is stored; field-level storage configuration is not supported.
3. P0 string matching is exact and case-sensitive.
4. Date and timestamp are separate logical and index types.
5. Decimal values use a declared fixed precision and scale.
6. Secondary postings contain stable document IDs and always resolve through the primary index.
7. All canonical persistent and mutable engine structures are mmap-native; only bounded runtime metadata and working state may live exclusively on the heap.
8. Published mapped segments are immutable.
9. Custom code uses sandboxed WebAssembly, not native plugins.
10. P0 schemas are immutable after collection creation.
11. Partition and subkey fields are reserved for a later clustered implementation.
12. Expiration is configured at the collection level as a default policy, with optional document-level `ttl` or `expire_at` controlled by `DENY`, `SHORTEN_ONLY`, or `ANY`.
13. A committed document stores one absolute effective expiration; collection-policy changes do not retroactively modify existing versions.
14. Non-key fields may be scalars or one-dimensional arrays of the declared scalar type.
15. The engine accepts flat documents only; clients must flatten nested JSON before submission.
16. Indexed arrays use document-level “any element matches” semantics and deduplicate postings for repeated elements.
17. Multiple independent queries use one server-streaming gRPC call with caller-defined query IDs; results may complete out of order and are correlated by ID and chunk sequence.
18. In cluster mode, each logical query uses topology-aware bounded scatter/gather and a streaming/bounded reducer; incomplete results are never presented as complete.
19. Storage Format V1 uses pointer-free little-endian files, fixed headers, relative 64-bit offsets, immutable segments, block checksums, whole-file manifest digests, and copy-on-write manifests without initial general compression or native file encryption.
20. Primary-key lookup uses immutable mmap-native open-addressed hash segments with full-key verification; document-ID resolution uses a dense fixed-entry mmap table; mutable primary changes use bounded mapped deltas.
21. Equality indexes use mmap-native exact-value dictionaries plus adaptive inline/sparse/bitmap postings; numeric, date, and timestamp ranges use sorted immutable value/document-ID runs.
22. Records use a versioned header, null bitmap, field directory, fixed-width area, variable-width area, and checksum; arrays preserve order and duplicates.
23. P0 durability is `CACHE_ASYNC`: logical commit publication is atomic, request-path durable flush is omitted, and an acknowledged suffix may be lost on failure; future `SYNC` group commit is P1.
24. P0 reads use mapping-safe `READ_COMMITTED_CACHE` views and best-effort cursors during concurrent mutations; historical MVCC and repeatable-read snapshots are deferred.
25. V1 failures preserve safe reads when possible, quarantine rebuildable secondary corruption, fail primary/catalog corruption closed, and recover only fully valid persisted generations.

## 25. Recommended first implementation slice

The first vertical slice should prove:

```text
Parse one YAML collection
  -> create catalog entry and mmap files
  -> insert a document
  -> resolve it by primary key
  -> build one string reverse index
  -> execute an equality filter
  -> replace and delete the document atomically
  -> restart and map the same structures
  -> verify results against a reference model
```

This slice validates the highest-risk design choices—the primary/secondary identity model, visibility rules, and mmap-native file formats—before expanding the schema, query language, or gRPC surface.

## 26. Phased implementation and verification plan

The phases below are implementation gates. A phase is complete only when its development scope, exit expectations, integration tests, and load tests pass. Later-phase scaffolding may begin early, but no later capability may bypass an incomplete storage/correctness gate.

### 26.1 Common test and load-test rules

All phases must follow `AGENTS.md`, including real-server integration testing through generated/public drivers.

Every load test must:

- Use a release build from the exact tested commit.
- Record operating system, CPU, cores, memory, storage, filesystem, Rust version, target triple, configuration, dataset version, and random seed.
- Run correctness checks during or immediately after load.
- Report throughput plus p50, p95, p99, and p99.9 latency.
- Report CPU, heap, mapped virtual bytes, RSS, allocation rate, page faults where available, disk bytes/operations, open files, queue depths, and background-work metrics.
- Run a warm-mapping case and, when storage behavior is involved, a cold/page-fault-sensitive case.
- Include at least five measured repetitions after warmup and report median plus variability.
- Preserve machine-readable results as CI artifacts.
- Compare with the previous accepted baseline on the same class of hardware.
- Require explicit review for more than 5% throughput regression or more than 10% p99 regression unless measurement variance or a documented correctness/security tradeoff explains it.

Load tests must include both:

1. Fixed-load latency tests below saturation.
2. Capacity tests that increase concurrency until throughput stops improving or an admission limit is reached.

Initial engineering goals on the selected reference host are:

- Warm primary-key retrieval p99 below 2 ms.
- Selective indexed-query p99 below 10 ms.
- No correctness differences under concurrent writes.
- Stable bounded memory and no unbounded queue growth.

These are engineering gates, not public cross-hardware promises.

### Phase 0 — Repository, API skeleton, server lifecycle, and test foundation

#### Development

- Create the application source repository and place `AGENTS.md` at its root.
- Add the verbatim Server Side Public License, Version 1 (SSPL v1.0), subject to final legal confirmation; do not use an “or later version” grant unless explicitly approved.
- Pin stable Rust using `rust-toolchain.toml` and commit `Cargo.lock`.
- Create logical crates/modules for server, API, catalog, storage, index, query, functions, observability, integration tests, and benchmarks.
- Define the initial `srotara.v1` Protobuf package with server information, liveness, readiness, typed error details, and placeholder collection/document/query services.
- Start a real Tonic gRPC server with loopback-only development defaults.
- Implement structured logging, request IDs, graceful shutdown, and exclusive data-directory locking.
- Build the shared integration-test harness described in `AGENTS.md`.
- Add GitHub Actions for formatting, linting, unit/component tests, real-server integration tests, Windows x64 builds, Linux x64 builds, artifacts, and test reports.
- Add a deterministic dataset generator and benchmark-result schema.

#### End-of-phase expectations

- A clean checkout builds on Windows x64 and Linux x64.
- The server starts with an empty data directory, becomes ready, returns version/capability information, and shuts down without orphan processes or stale locks.
- A generated Rust driver and at least one non-Rust generated client can call lifecycle APIs.
- CI produces installable preview artifacts for both required x64 platforms.
- Test harnesses can start isolated servers in parallel with unique ports and directories.

#### Integration tests

- Start/readiness/shutdown on Windows and Linux.
- Invalid configuration and unsupported configuration version.
- Two servers attempting to own the same data directory.
- Unique ephemeral ports and directories across parallel workers.
- Loopback plaintext permitted in development mode and remote plaintext rejected.
- Deadline, cancellation, oversized message, and malformed Protobuf behavior.
- Server crash and harness process-tree cleanup.
- Packaged-binary extraction, startup, version, and health smoke test.

#### Load tests

- Start and stop the server 100 times while checking handle, process, and temporary-directory cleanup.
- Run at least 100 concurrent clients issuing liveness, readiness, and server-information calls for five minutes.
- Measure gRPC connection establishment and unary-call latency.
- Verify flat RSS/handle growth after steady state.
- Establish the first CI performance baseline; no absolute data-query target applies yet.

### Phase 1 — Storage Format V1, catalog, schemas, and manifests

#### Development

- Publish `storage-format-v1.md` with exact layouts for every V1 file kind.
- Freeze the primary hash algorithm/version, seed encoding, probing strategy, slot layout, load factor, probe bound, block size, and alignment after focused benchmarks.
- Implement the 64-byte common file header, checked readers, CRC32C blocks, SHA-256 manifest digests, feature flags, and compatibility validation.
- Implement generation-numbered catalog and manifest files with same-directory atomic replacement.
- Implement collection IDs, normalized schema encoding/fingerprints, YAML bootstrap, gRPC creation/list/get/delete, expiration-policy versioning, and status APIs.
- Implement safe mmap ownership abstractions and validated typed byte views.
- Add golden Windows/Linux fixtures and malformed/truncated fixtures.

#### End-of-phase expectations

- Multiple empty collections can be created from YAML or gRPC and remain identical after restart.
- Startup maps and validates catalog/manifest files rather than reconstructing them from ad hoc state.
- Interrupted collection creation or deletion never publishes a half collection.
- Unsupported format versions and flags fail closed.
- The storage abstraction owns all unsafe mmap code used by later phases.

#### Integration tests

- YAML/gRPC schema normalization and fingerprint equivalence.
- Duplicate collection, invalid names, zero/multiple keys, arrays, decimal, date, and timestamp schema validation.
- Concurrent create/delete/update-expiration operations.
- Restart with 1, 100, and 10,000 empty collection definitions.
- Crash injection before/after catalog file flush and manifest replacement.
- Header, section, offset, checksum, version, flag, and referenced-file corruption.
- Cross-platform golden-file reads on Windows x64 and Linux x64.
- Data-directory path traversal, permissions, and exclusive locking.

#### Load tests

- Create/list/get 10,000 collection descriptors with bounded pagination.
- Run concurrent catalog reads while repeatedly creating/deleting isolated collections.
- Measure startup time, heap, mapped bytes, and open-file count as collection count grows.
- Verify startup work grows with catalog/manifest metadata, not decoded future document capacity.
- Benchmark candidate primary hash/probing layouts and record the selected V1 parameters.

### Phase 2 — Canonical records, primary index, CRUD, bulk ingestion, and cache recovery

#### Development

- Implement Canonical Record Encoding V1 for all scalar and one-dimensional array types.
- Implement immutable mmap open-addressed primary-key hash segments with full-key verification.
- Implement the dense mmap document-ID table and bounded mutable primary hash/delta.
- Implement the mapped recovery log and complete checksummed mutation frames.
- Implement `CACHE_ASYNC` logical commit publication, visible/durable sequences, background flush, basic sealing, and recovery.
- Implement `PutDocument`, `PutDocuments`, `GetDocument`, `BatchGetDocuments`, and `DeleteDocument`.
- Implement mapping-safe `READ_COMMITTED_CACHE` read views.
- Implement per-document version, tombstone, expiration metadata storage, and status metrics.
- Add disk-full/backpressure behavior for mutable record and primary structures.

#### End-of-phase expectations

- Clients can store, retrieve, replace, delete, and bulk-load complete typed documents by key.
- Primary-key lookup never scans record segments or reconstructs a heap-wide key map.
- Record and primary-index changes become logically visible together.
- A crash recovers a valid persisted prefix; recent acknowledged `CACHE_ASYNC` writes may be lost but partial mutations never appear.
- Restart maps existing sealed structures and replays only valid mutable frames.
- One million records can be loaded through the public streaming API with bounded memory.

#### Integration tests

- Round-trip every scalar and array type, limits, nulls, empty arrays, Unicode, bytes, decimal boundaries, and timestamps.
- Missing nullable versus missing non-nullable fields.
- Insert, replace, delete, delete-missing, key immutability, and document-ID stability.
- Hash collisions with full-key verification.
- Primary-table load-factor/probe-bound sealing and backpressure.
- Bulk mixed success/failure, correlation IDs, cancellation, slow producer/consumer, and lost response retry.
- Concurrent same-key and different-key writes.
- Read-view safety during sealing and deletion.
- Crash injection at each mutation-frame, delta, visible-sequence, flush, and seal boundary.
- Disk full, short write, background flush failure, invalid recovery tail, and restart.
- Cross-platform record fixtures and fuzzed record readers.

#### Load tests

- Stream at least 1,000,000 documents with controlled field sizes and arrays.
- Measure bulk ingest documents/second, bytes/second, write latency, visible/durable lag, and sealing pauses.
- Run warm and cold primary-key reads across hit and miss workloads.
- Run read-only, write-only, and mixed 90/5/5 read/put/delete workloads.
- Vary concurrency from 1 to saturation and key distributions from uniform to hot-key skew.
- Gate warm primary-key p99 below 2 ms on the reference host.
- Verify heap remains within configured budget and startup does not allocate proportional to all keys/documents.

### Phase 3 — Equality secondary indexes, arrays, and Boolean candidate execution

#### Development

- Implement mmap exact-string dictionaries.
- Implement inline, sparse delta-encoded, Roaring-style, and dense posting representations.
- Implement null/live-document bitmaps.
- Implement mapped secondary additions/removals and candidate validation through the primary index.
- Implement equality query planning for scalar strings and compatible exact-value types.
- Implement array membership indexing with per-document posting deduplication.
- Implement posting intersection, union, and complement for `AND`, `OR`, and `NOT`.
- Implement query explain counters and cardinality/statistics collection.

#### End-of-phase expectations

- Equality and array-membership queries return results equivalent to a full-scan oracle.
- Replacements, deletes, expirations already stored in records, and stale postings never expose invalid documents.
- Query execution chooses bounded posting representations without deserializing complete indexes.
- One collection can sustain five indexed fields over one million documents.

#### Integration tests

- High/low-cardinality strings, nulls, empty arrays, duplicate array elements, and Unicode.
- Every posting representation and transitions selected during sealing.
- Insert/replace/delete index maintenance.
- Nested `AND`, `OR`, and `NOT`, including live-universe complement behavior.
- Duplicate candidate suppression.
- Stale posting validation against primary versions/tombstones.
- Explain output, index statistics, corrupt posting blocks, and index quarantine.
- Indexed results versus an independently implemented full-scan evaluator.
- Ten million randomized mutations begin in this phase and remain a continuing gate.

#### Load tests

- One million documents with at least five equality/array indexes.
- Query selectivities near 0%, 0.1%, 1%, 10%, 50%, and 100%.
- Posting densities that force every representation.
- Concurrent equality queries with continuous replacements/deletes.
- Measure candidate generation, primary validation, document loading, posting bytes, read amplification, and p99/p99.9.
- Gate selective indexed queries toward the below-10-ms p99 engineering target.
- Verify no unbounded heap expansion while intersecting or unioning large postings.

### Phase 4 — Range indexes, TTL, residual predicates, deterministic ordering, and pagination

#### Development

- Implement sortable encodings for integers, floats, decimals, dates, and timestamps.
- Implement immutable sorted range runs plus mapped additions/removals.
- Implement inclusive/exclusive equality/range planning and array “any element matches” behavior.
- Implement built-in typed residual predicates after indexed candidate reduction.
- Implement collection/document TTL calculation, primary expiration checks, expiration cleanup, and metrics.
- Implement deterministic `document_id ASC` ordering, limits, best-effort cursors, cursor integrity, and pagination.
- Complete query AST limits and driver conformance.

#### End-of-phase expectations

- Numeric, date, and timestamp ranges match the reference evaluator at all boundaries.
- TTL makes documents immediately logically invisible without waiting for cleanup.
- Built-in residual logic never runs before available index reduction.
- Pagination is deterministic for unchanged datasets and explicitly best-effort during concurrent mutations.
- Query resource limits fail predictably without destabilizing the server.

#### Integration tests

- Numeric minimum/maximum, negative/zero, infinities, rejected indexed NaN, decimal precision/scale, date, and timezone-normalized timestamp boundaries.
- Inclusive/exclusive bounds, missing bounds, invalid types, and empty ranges.
- Multiple qualifying array elements with one returned document.
- TTL override policies, exact boundary, restart without TTL reset, clock rollback, and cleanup.
- Nested indexed/residual expressions and no-scan policy.
- Cursor tampering, query/collection mismatch, page boundaries, empty pages, exact limits, cancellation, and unchanged-data no-duplicate/no-omission.
- Range-index corruption and rebuild.

#### Load tests

- One million documents with numeric/date/timestamp scalar and array indexes.
- Narrow, medium, and wide ranges at several cardinalities.
- Concurrent TTL churn with continuous queries and cleanup.
- Pagination over large result sets with fast and slow clients.
- Mixed equality/range/residual workload under writes and sealing.
- Measure range seek/read amplification, deduplication memory, expiration-filter cost, cleanup backlog, and latency.
- Gate selective equality/range queries below 10-ms p99 on the reference host.

### Phase 5 — Correlated parallel multi-query execution

#### Development

- Implement `ExecuteQueryBatch` server streaming and driver-level correlated futures/maps.
- Implement bounded per-batch and global scheduling, fairness, deadlines, cancellation, response chunk sequencing, and backpressure.
- Ensure batch and single queries share the same planner/executor.
- Add batch/query/resource metrics without unbounded query-ID labels.
- Add response deduplication metadata for safe read retries.

#### End-of-phase expectations

- Independent queries execute concurrently within configured limits.
- Fast queries return before unrelated slow queries complete.
- Each result, chunk, completion, and error maps to the correct query ID.
- One failed query does not cancel successful siblings by default.
- Batches cannot starve ordinary queries or explode into unbounded tasks/buffers.

#### Integration tests

- Fast, slow, empty, invalid, timed-out, cancelled, and resource-limited sibling queries.
- Duplicate/missing/oversized query IDs and invalid batch IDs.
- Interleaved result chunks and chunk-sequence reconstruction.
- Client disconnect, stream cancellation, backpressure, and retry/deduplication.
- Batch fairness against single-query and ingestion traffic.
- Equivalent results/errors/cursors between batch and individual calls.
- Parallel test batches with isolated collections and identifiers.

#### Load tests

- Batch sizes 1, 2, 8, 32, and 128.
- Compare one batch RPC with equivalent independent gRPC calls.
- Mix fast selective, wide range, residual, empty, and intentionally slow queries.
- Vary concurrent batches and ordinary-query traffic to saturation.
- Measure per-query queue/execute/serialize latency, batch completion, fairness, response buffering, CPU, and task count.
- Gate against head-of-line blocking: completed fast-query responses must be delivered before the slowest sibling finishes.
- Verify aggregate memory remains bounded by admission configuration.

### Phase 6 — Full sealing, compaction, corruption recovery, and operational hardening

#### Development

- Complete record, primary, equality, range, null, tombstone, expiration, and manifest compaction.
- Implement configurable compaction levels/triggers, I/O/CPU/memory budgets, and global admission.
- Implement orphan discovery, pending reclamation, old-mapping retirement, and disk-headroom enforcement.
- Implement secondary-index quarantine and online/offline rebuild from authoritative records.
- Implement administrative flush/seal, compaction, rebuild, and operation-status APIs.
- Complete failure injection, corruption tooling, storage diagnostics, and recovery metrics.
- Validate data sets larger than the heap budget and cross-platform mapped-file behavior.

#### End-of-phase expectations

- Continuous writes do not cause unbounded segment, tombstone, posting, or recovery-log growth.
- Compaction preserves visible results and never invalidates active mappings.
- Secondary corruption is isolated and rebuildable; primary/catalog corruption fails closed.
- Recovery is idempotent across crashes during all storage-maintenance boundaries.
- Mapped data larger than the configured heap remains queryable.

#### Integration tests

- Every compaction trigger and administrative operation.
- Readers held across manifest replacement and old-file retirement.
- Crash before/during/after each compaction file, checksum, manifest, and deletion boundary.
- Orphan output, partial manifest, missing referenced file, deletion failure, and restart.
- Secondary quarantine/rebuild while primary reads continue.
- Primary/catalog corruption fail-closed behavior.
- Disk high-water marks, emergency reserve, read-only/degraded transition, and recovery.
- Repeated recovery crashes and idempotency.
- Windows/Linux mapping, rename, deletion, and file-lock semantics.
- Ten million randomized mutations with zero reference-model drift.

#### Load tests

- Data set larger than the configured heap budget.
- Mixed reads, writes, equality/range queries, TTL, bulk loading, and multi-query during compaction.
- Warm/cold mappings and page-fault-sensitive random access.
- High overwrite/delete/expiration workloads that generate reclaimable data.
- Forced slow disk, limited I/O budget, disk pressure, and compaction backlog.
- Measure foreground p99/p99.9, write amplification, read amplification, bytes reclaimed, durable lag, and recovery time.
- Maintenance should not cause more than the documented/approved foreground regression; an initial review threshold is 25% p99 degradation under active compaction.
- Run at least one 24-hour soak with bounded memory, handles, mappings, queues, and file counts.

### Phase 7 — Production security, operational profile, and release qualification

#### Development

- Finalize TLS, authentication, authorization-context, admin-listener, reflection/debug, and production-profile specifications.
- Enforce production remote-listener security and restrictive data-directory permissions.
- Complete quotas, safe errors, audit/security events, secret redaction, dependency scanning, SBOM, provenance, and release signing.
- Produce Windows x64, Linux x64 GNU/musl, and multi-platform OCI artifacts according to `AGENTS.md`.
- Publish installation, configuration, upgrade/compatibility, troubleshooting, capacity, and benchmark documentation.
- Add dashboards/alerts for visible/durable lag, errors, disk pressure, compaction, corruption, and query admission.

#### End-of-phase expectations

- The server is safe to distribute as an experimental public build.
- Production mode refuses insecure remote defaults.
- Packaged artifacts pass the same driver-based smoke/restart flow as source builds.
- Release artifacts are checksummed, attested, documented, and reproducible enough for independent verification.
- Operators can identify degraded storage/query state without inspecting internal files.

#### Integration tests

- TLS/mTLS/auth success and failure, role/context propagation, separate admin listener, and production startup refusal.
- Oversized/malformed requests, quota bypass through batches/streams, slow clients, cancellation, and safe errors.
- Secret/path/document-value redaction in logs and errors.
- Non-root container, read-only root filesystem, writable data volume, readiness, shutdown, and restart.
- Download/extract/pull public artifacts, verify integrity, start, load, query, restart, and remove.
- Upgrade/open compatibility for every supported V1 format fixture.

#### Load tests

- Repeat core key/query/bulk/multi-query tests with production TLS and authorization enabled.
- Measure security overhead versus development baseline.
- Run many principals/streams/batches to validate fairness and quota isolation.
- Run packaged Windows/Linux binaries and each OCI architecture under the same reference workload.
- Publish the reproducible benchmark report with hardware/configuration and no disabled production controls.

### Phase 8 — Sandboxed WebAssembly custom predicates

#### Development

- Publish the V1 row-oriented guest ABI and typed value/array encoding.
- Implement function registration/get/list/delete, version pinning, digest/signature metadata, and mmap-native module storage.
- Integrate Wasmtime with deny-by-default imports, fuel, epoch/time interruption, memory/stack/output/candidate limits, and bounded instance/compile caches.
- Execute custom predicates only after indexed candidate reduction by default.
- Add per-function metrics, safe traps, cancellation, and production authorization hooks.

#### End-of-phase expectations

- Approved guest modules from at least two source languages execute deterministically over declared fields.
- Host capabilities and undeclared document data remain inaccessible.
- Hostile modules terminate within limits without destabilizing unrelated requests.
- Function versions survive restart and remain immutable/version-pinned.

#### Integration tests

- Registration lifecycle, duplicate versions, invalid ABI/import/export, digest mismatch, and restart.
- Scalar/array/null arguments and undeclared-field denial.
- Valid predicates after indexed candidate reduction.
- Infinite loop, memory growth, deep stack, huge output, trap, timeout, cancellation, and concurrency exhaustion.
- Function update while queries pin the previous version.
- Production authorization and safe error/log behavior.

#### Load tests

- Compare built-in residual predicates with equivalent Wasm predicates across candidate counts.
- Vary module count, compile concurrency, instance-pool size, fuel, and memory.
- Mix valid, trapping, timing-out, and hostile predicates with ordinary key/query traffic.
- Measure per-candidate overhead, cache hit/miss, compile time, fuel, memory, p99, and scheduler fairness.
- Verify resource enforcement remains bounded at maximum concurrent function execution.

### Phase 9 — Clustered partition query milestone

This phase begins only after the single-server core meets its exit criteria. Replication and automatic failover may be separate subsequent phases, but partition-aware query execution must preserve the single-server engine.

#### Development

- Activate collection partition identities and versioned topology epochs.
- Define partition-key hashing and routing metadata.
- Implement multi-node topology discovery, partition ownership, coordinator selection, and gateway/smart-client paths.
- Implement partition pruning, bounded scatter/gather, map execution on existing mmap-native local engines, and bounded/streaming reduce.
- Implement global ordering, deduplication, limits, cursors, completeness, consistency levels, cancellation, retry, and backpressure.
- Build a real multi-process cluster integration harness with fault injection.

#### End-of-phase expectations

- Point-routable queries target only owning partitions.
- Multi-partition results match a single-server reference dataset for the declared consistency contract.
- Nested batch × partition parallelism remains globally bounded.
- Missing partitions and partial results are explicit; incomplete data is never presented as complete.
- Single-server mode retains its direct path without coordinator/network overhead.

#### Integration tests

- Three- and five-node topology/partition ownership.
- Smart-client and gateway/coordinator routing.
- Partition pruning, scatter/gather, reduce, global ordering, deduplication, cursor, and query-ID correlation.
- Stale topology, ownership movement, bounded retry, slow partition, unavailable partition, and coordinator death.
- Cancellation/backpressure propagation to every participating server.
- Strong/read-your-writes refusal to fall back silently and explicit availability-oriented stale reads.
- Partial-result opt-in with missing partitions and per-partition errors.
- Results compared with one-server oracle data.

#### Load tests

- One, three, and five nodes with controlled partition counts and balanced/skewed data.
- Point, single-partition, and all-partition queries.
- Batch sizes combined with partition fan-out to stress global admission.
- Slow-node, slow-disk, unavailable-partition, topology-change, and coordinator-placement scenarios.
- Measure scale-out throughput, coordinator CPU/memory, network bytes, map/reduce time, skew, retries, p99/p99.9, and completeness.
- Verify adding nodes improves capacity for partitionable workloads without materially regressing single-partition latency beyond the documented coordination cost.
