# Srotara — Engineering Laws

## Purpose and scope

These instructions apply to every task that writes, changes, reviews, or refactors application code, storage formats, APIs, tests, benchmarks, or architecture.

They are mandatory engineering constraints, not optional preferences. A change is incomplete until it demonstrates compliance with the applicable laws below.

When this project gains a separate source-code repository, this file must be placed at that repository's root as `AGENTS.md` so coding agents apply it automatically.

## Source of truth

Before making a change, read the applicable requirements in this order:

1. `docs/srotara-core-engine-requirements.md`
2. `docs/srotara-detailed-requirements.md`
3. `docs/srotara-product-plan.md`
4. Accepted architecture decision records and file-format specifications

If documents conflict, stop and identify the conflict. Do not silently choose the easiest interpretation.

## Law 1 — High throughput and very low response time are always important

Performance is a correctness dimension for this engine. A functionally correct change that causes an unexplained material throughput or tail-latency regression is not complete.

### Required behavior

- Design for high concurrency, bounded work, predictable memory use, and stable tail latency.
- Optimize for throughput and p95, p99, and p99.9 latency—not only average or p50 latency.
- Preserve a direct, short path for primary-key operations and selective indexed queries.
- Keep CPU-heavy work away from async I/O executor threads.
- Apply backpressure before queues, memory, file descriptors, or background work become unbounded.
- Prefer work proportional to the result or candidate set rather than the collection size.
- Decode only the fields required for projection or predicate evaluation.
- Reject or explicitly authorize unbounded scans.
- Budget compaction, flushing, recovery, expiration cleanup, index building, and custom predicates so maintenance cannot monopolize foreground resources.

### Hot-path restrictions

Hot request paths must avoid, unless benchmark evidence justifies them:

- Full collection or full index scans
- Heap allocation per posting, field, or comparison
- Repeated parsing or normalization of the same value
- Copying complete documents when only selected fields are needed
- Global locks or collection-wide exclusive locks
- Lock acquisition per index posting
- Synchronous filesystem or network I/O on async executor threads
- Unbounded channels, buffers, batches, retries, or task creation
- Nondeterministic algorithms with pathological worst cases
- Hidden reconstruction of mmap data into heap-resident maps or trees

### Measurement requirements

For any change that can affect runtime behavior:

1. Establish a before-change baseline or identify the existing published baseline.
2. Benchmark the same workload before and after the change.
3. Record throughput, p50, p95, p99, and p99.9 latency.
4. Record heap use, mapped bytes, resident memory, allocation rate, and relevant I/O.
5. Test both warm mappings and cold/page-fault-sensitive mappings when storage access changes.
6. Include concurrent reads, writes, and maintenance when the changed path can interact with them.
7. Explain any material regression and do not accept it without an explicit architectural decision.

Microbenchmarks are useful but cannot replace an end-to-end workload for a user-visible path.

Correctness, durability, isolation, and bounds checks must not be removed to improve a benchmark. Optimize their implementation instead.

## Law 2 — Learn from other cache and storage engines before designing

Do not invent a storage, indexing, concurrency, replication, recovery, or query pattern without examining relevant prior art.

### When prior-art research is mandatory

Research is required before substantial changes involving:

- Record layout or serialization
- Primary or secondary indexes
- Mutable deltas, WAL, sealing, or compaction
- Expiration, eviction, or cleanup
- Query planning and candidate combination
- Concurrency control or snapshots
- Memory management and caching
- Persistence and recovery
- Replication, partitioning, membership, or failover
- Client routing, batching, or backpressure
- Custom predicate execution
- Operational safety or resource admission

Mechanical edits that cannot change behavior—such as a spelling correction—do not require new research.

### Research method

- Examine at least two relevant established systems; examine three when the decision affects a foundational format or distributed protocol.
- Prefer primary sources: official architecture documents, specifications, source code, maintainers' design notes, and reproducible benchmarks.
- Choose systems relevant to the problem rather than comparing the same fixed list every time.
- Consider Redis/Valkey, Dragonfly, Garnet, Aerospike, Hazelcast, Ignite, RocksDB, LMDB, and mature search/index engines where applicable.
- Identify the workload and constraints for which each pattern was designed.
- Record advantages, disadvantages, failure behavior, memory amplification, write amplification, and operational complexity.
- Select the pattern that best fits this engine's requirements; do not blindly copy the most popular implementation.
- Cite the reviewed sources in the design note, pull request, or architecture decision record.
- Respect licenses. Learn from patterns and public interfaces; never copy incompatible source code.

### Required decision record

For a material design choice, record:

| Question | Required answer |
|---|---|
| What problem and workload are being addressed? | Include scale, read/write mix, latency sensitivity, and failure assumptions |
| Which systems were examined? | Name the systems and link primary sources |
| What patterns do they use? | Summarize data structures, algorithms, and tradeoffs |
| Which pattern was selected? | Explain why it fits this engine |
| Which alternatives were rejected? | Explain the concrete mismatch or cost |
| How will the decision be verified? | Identify correctness, performance, recovery, and failure tests |

## Law 3 — Build toward the final single-server and clustered system

Every implementation must work well in single-server mode and remain compatible with the intended clustered architecture.

Single-server mode is a first-class deployment, not a temporary mock. Cluster mode must extend the same storage, catalog, document, index, and query semantics rather than replace them with a separate engine.

### CAP rule

CAP does not permit consistency and availability to both be guaranteed during every network partition. Do not claim a universal “best of all three.”

Instead, design the best explicit behavior for each operation:

- The control plane must favor consistency for schemas, collection identity, index definitions, topology, ownership, and security policy.
- Each data-plane operation must document whether it requires the current primary, may read a replica, may return stale data, or must fail during a partition.
- Strong or read-your-writes behavior must never silently degrade to stale behavior.
- An availability-oriented stale read must be explicit in collection policy or request consistency level and must expose freshness/version metadata.
- Split-brain writes must not be introduced without a defined conflict-resolution and index-convergence model.

### Single-server requirements

- Do not require a cluster coordinator, network hop, or distributed consensus for local operation.
- Use direct local calls beneath transport adapters.
- Preserve atomic record-and-index visibility within the process.
- Keep startup, recovery, and administration simple for one node.
- Benchmark single-server mode independently; cluster abstractions must not impose unnecessary local overhead.

### Cluster-readiness requirements

Even before clustering is implemented:

- Use stable collection, partition, document, segment, schema, and commit identities.
- Do not assume a document ID is globally unique without its collection and partition identity.
- Keep routing and replication outside the core storage/index algorithms.
- Make operations idempotent where network retries will eventually occur.
- Version wire protocols, file formats, manifests, schemas, and custom-function ABIs.
- Preserve deterministic encodings and comparisons across operating systems and nodes.
- Define snapshot, commit, and visibility boundaries explicitly.
- Do not expose physical mmap offsets as durable distributed identities.
- Do not bake node-local paths or addresses into logical records.
- Separate control-plane metadata from data-plane records.
- Leave room for partition ownership, replica progress, topology epochs, and fencing tokens.

### Required impact analysis

Every material change must answer:

1. What is the single-server fast path?
2. What identity, ordering, or visibility assumptions does the change introduce?
3. How will the behavior work when data is partitioned?
4. How will retries, replication, failover, and stale replicas affect it?
5. Does the change force a CAP tradeoff, and if so, what is the explicit contract?

## Law 4 — The application must be mmap-native

Mmap is the engine's native storage and access model, not a persistence layer attached to heap-native data structures.

### Mmap-native definition

- Canonical persistent records and indexes use versioned file formats designed for direct mapped access.
- Query and lookup code operates on validated mapped byte ranges.
- Startup maps immutable structures instead of rebuilding equivalent full heap-resident object graphs.
- Mutable records and indexes use bounded mmap-backed append-only deltas, a mapped recovery log, or copy-on-write mapped structures.
- Published mappings are immutable.
- Compaction writes new files and atomically publishes a new manifest.
- Heap state is limited to bounded runtime metadata, caches, request state, and working buffers.

### Required mmap-native structures

Unless an accepted architecture decision proves otherwise, the following must be mmap-native:

- Collection catalog snapshots and manifests
- Document record segments
- Primary-key dictionaries and indexes
- Document-ID-to-record-reference indexes
- Secondary-index dictionaries and postings
- Numeric, date, and timestamp range runs
- Array-element postings
- Null, tombstone, version, visibility, and expiration structures
- Write-ahead/recovery logs
- Mutable data and index deltas
- Registered WebAssembly modules and metadata

### Safety rules

- Published mapped files must never be modified or truncated in place.
- Mapping lifetimes must own or pin the underlying file and prevent premature deletion.
- Every mapped file must declare magic, kind, format version, byte order, collection identity, schema version, lengths, offsets, and checksums.
- Every offset and length must use checked arithmetic and be validated before access.
- Corrupt, truncated, wrong-kind, or wrong-version files must fail closed.
- Unsafe Rust and byte casting must be isolated behind a small reviewed storage boundary.
- Every unsafe block must contain a `SAFETY:` explanation of its invariants.
- Never expose raw mapped pointers or unchecked offsets to other crates.
- Do not hold Rust references across remapping, truncation, or file replacement.
- Old mappings may be retired only after all snapshots and readers release them.
- Treat externally modified mapped files as unsupported and detect tampering where practical.

### Performance and recovery rules

- Avoid copying mapped records or postings unless transformation is necessary.
- Do not deserialize an entire collection at startup.
- Do not create a heap hash map containing every primary key.
- Seek directly to relevant dictionary, posting, range, or record blocks.
- Keep metadata needed for a lookup compact, bounded, and mmap-backed when it scales with data.
- Test datasets larger than the configured heap budget.
- Measure mapped virtual bytes separately from resident memory and heap.
- Test warm and cold mappings, page faults, compaction, and read amplification.
- Crash injection must cover append, flush, seal, manifest publication, and compaction.
- Recovery must return a valid prefix of acknowledged commits without publishing partial files.

Any proposal to make a canonical structure heap-native requires an explicit architecture decision that explains why mmap-native access is technically unsuitable, quantifies the memory cost, and receives project-owner approval.

## Law 5 — Thorough integration tests are the primary behavioral evidence

Integration tests are more important than isolated unit tests for proving application behavior. The engine's most important guarantees cross process, gRPC, catalog, storage, mmap, index, query, recovery, concurrency, and eventually cluster boundaries. Those guarantees cannot be established by testing one function in isolation.

Every user-visible feature, bug fix, storage change, and refactor that can change behavior must be exercised through the public driver/gRPC surface against a real running server.

Unit tests remain required where they provide faster and more precise coverage of:

- Pure algorithms and data-structure invariants
- Encoding, decoding, normalization, and comparison boundaries
- Checked offset and length arithmetic
- Mapped-file parsers and unsafe storage boundaries
- Query-expression truth tables
- Error conversion
- Deterministic schedulers and small state machines

Unit tests are complementary evidence. A cross-component feature is not complete merely because its unit tests pass.

### Integration-test definition

A normal integration test must:

1. Build or locate the actual server executable.
2. Start the server as a child process with test-controlled configuration.
3. Wait for explicit readiness.
4. Create the required collections through YAML bootstrap or the public administration API.
5. Load a deterministic dataset through the public driver/gRPC API.
6. Execute the behavior through the same public driver API an application uses.
7. Assert responses and externally observable server state.
8. Remove test-specific data.
9. Shut down the server and verify process/resource cleanup.

Calling internal Rust engine functions directly is a component test, not an integration test.

Tests for corruption, recovery, or migration may manipulate files only after the server process has released the relevant mappings, unless the test explicitly validates unsupported external modification behavior.

### Standard test harness

The repository must provide one shared integration-test harness rather than allowing each test to invent its own lifecycle code.

The harness must support:

- Building or resolving the server binary once per test run
- Starting one server or a multi-node cluster
- Creating unique temporary data, configuration, log, and artifact directories
- Binding listeners to OS-assigned ports
- Discovering the final advertised gRPC and administration addresses
- Waiting for health and readiness with a deadline
- Creating generated or official driver clients
- Loading deterministic fixtures
- Generating unique collection names, document keys, batch IDs, and query IDs
- Capturing process output, structured logs, metrics, configuration, and random seeds
- Graceful shutdown
- Forced process-tree termination after a deadline
- Cleanup that runs even when setup, the test body, or an assertion fails
- Retaining diagnostic artifacts on failure
- Deleting disposable artifacts on success

Tests must not rely on a developer's existing server, fixed local port, home directory, global data directory, or manually prepared state.

### Server startup requirements

- Start the actual compiled server executable, not a mock server.
- Use a unique temporary data directory for each isolated server or test worker.
- Use port `0` or an equivalent OS-assigned-port mechanism rather than fixed ports.
- Pass configuration explicitly; do not depend on ambient developer configuration.
- Disable unrelated external dependencies unless the test is specifically exercising them.
- Wait for a readiness API that proves catalog recovery and required listeners are ready.
- Do not treat “the TCP port opened” as complete readiness.
- Fail startup with a bounded deadline and include captured logs in the failure.
- Record the executable version/commit, configuration, data-format version, and test-run identity.
- Verify the child process exits at teardown; do not leave orphan server processes.

### Dataset requirements

Every fixture dataset must be:

- Deterministic
- Versioned
- Reproducible from source
- Bounded for the test tier
- Documented with expected record count and important cardinalities
- Loaded through supported public ingestion APIs
- Verified after loading before behavioral assertions begin

The standard dataset should include:

- Unique and duplicate indexed values
- High- and low-cardinality string fields
- Positive, negative, zero, minimum, and maximum numeric boundaries
- Decimal precision/scale boundaries
- Dates and timestamps at important boundaries
- Null scalar and null whole-array fields where allowed
- Empty arrays
- Arrays with one and many elements
- Arrays containing repeated scalar values
- Indexed and non-indexed fields
- Expiring and non-expiring documents
- Documents that exercise multiple indexes
- Unicode and maximum-length strings

Dataset generation must use a fixed seed. If a test varies the seed, it must print and retain the failing seed.

### Base data and test-specific data

The harness may load a read-only base dataset once per isolated worker to reduce test time. Tests must never mutate a shared base collection.

When a test requires specific records, it must use one of these isolation patterns:

1. Create a unique collection for the test, load the necessary base subset and test-specific records, then delete the collection.
2. Use a collection already reserved exclusively for that test and delete all test-created keys afterward.

The unique identity must include at least:

- Test-run ID
- Worker ID
- Test ID
- Random collision-resistant suffix

Test-specific records must be inserted through the public driver API. Direct mmap or file writes are prohibited except in explicit corruption/file-format tests.

Cleanup must:

- Run from a `finally`, guard, fixture teardown, or equivalent always-run mechanism.
- Delete every test-specific document or, preferably, the entire test-specific collection.
- Wait for asynchronous collection deletion to complete.
- Verify that deleted keys and collections are no longer query-visible.
- Continue cleanup after an individual delete failure and report all cleanup failures.
- Remove the disposable data directory after the server process exits.

If cleanup cannot complete because the server crashed, the isolated data directory must still make the leftover state private to that test and disposable by the harness.

### Parallel-test isolation

Integration tests must run in parallel by default. Parallel execution must not change results.

- Never share mutable collections between tests.
- Never share document-key ranges between tests.
- Never share fixed ports or data directories.
- Never use process-global mutable configuration for test state.
- Never assume test execution order.
- Never depend on another test to create or clean data.
- Never use a human-readable test name alone as a unique identifier.
- Keep query IDs, batch IDs, request IDs, temporary paths, server identities, and collection names unique per test.
- Scope metrics and log assertions to the test's request, collection, server, or run identity.
- Bound total parallel servers and clusters to avoid host resource exhaustion.
- Make the worker count configurable for developer machines and CI.

Tests that intentionally require exclusive machine resources must be marked and scheduled in a separate serial group. “Flaky under parallel execution” is a defect, not a reason to make all integration tests serial.

### Synchronization and timing

- Do not use arbitrary sleeps to wait for readiness, indexing, expiration, compaction, recovery, replication, or deletion.
- Poll an observable condition with a monotonic deadline and bounded backoff.
- Prefer explicit operation-completion APIs and test hooks over polling.
- Use a controllable test clock for TTL and timestamp-boundary tests where possible.
- Use barriers or explicit signals for concurrency races rather than relying on timing luck.
- Give each operation and test a deadline.
- On timeout, report the awaited condition, current server state, and relevant logs/metrics.
- Do not assert tight wall-clock performance thresholds in correctness tests; use dedicated benchmarks for performance gates.

### Required behavioral coverage

For each applicable feature, integration coverage must include:

- Successful normal use
- Empty input and minimum boundaries
- Maximum allowed input boundaries
- Invalid type, schema, identifier, and malformed request errors
- Missing collection, field, document, function, or index behavior
- Duplicate and idempotent requests
- Concurrent independent operations
- Conflicting operations on the same key or collection
- Cancellation and deadlines
- Backpressure and resource limits
- Restart after clean shutdown
- Recovery after forced termination
- Expiration and cleanup where relevant
- Index correctness after insert, replace, delete, and restart
- Stable external error codes and safe error messages
- Metrics, explain output, and diagnostics needed to operate the feature
- Mmap behavior, including remapping/restart rather than heap reconstruction
- Single-server behavior
- Cluster routing, consistency, partial failure, and failover behavior when the feature has a clustered path

A bug fix must include an integration test that fails before the fix and passes after it whenever the bug is observable through a public API.

### Query and index oracle

Indexed query integration tests must compare results with a trustworthy oracle:

- A simple full-scan reference evaluator, or
- An independently implemented expected-result fixture for small cases

The oracle comparison must cover:

- Primary-key reads
- Scalar equality and ranges
- Array membership and array range semantics
- Nested boolean expressions
- Null behavior
- Duplicate array elements
- Replacements that change indexed values
- Deletions
- Expiration
- Pagination and cursors
- Custom predicates
- Correlated multi-query result mapping
- Distributed merge/deduplication when cluster tests apply

Do not derive expected results by calling the same planner, index, decoder, or predicate implementation being tested.

### Mmap and recovery integration tests

Integration tests must verify the actual persistent implementation:

- Restart maps existing immutable files without loading a full heap copy.
- Acknowledged writes recover according to the configured durability policy.
- TTL uses stored absolute expiration and does not restart after recovery.
- Compaction preserves visible records and indexes.
- Old mapped files remain valid for active snapshots and are reclaimed afterward.
- Corrupt/truncated headers, lengths, offsets, and blocks fail closed.
- A secondary index can be quarantined and rebuilt from authoritative records.
- Primary corruption never returns unverified data.
- Crash injection covers log append, flush, segment seal, checksum, manifest publication, and compaction replacement.
- Data sets larger than the configured heap budget remain queryable.

Tests must assert both returned data and memory/storage evidence such as heap bounds, mapped bytes, segment counts, manifest state, and recovery metrics.

### Cluster integration tests

Cluster functionality must be tested with real server processes, not only an in-memory topology mock.

The harness must be able to:

- Start multiple nodes with unique identities, ports, and data directories
- Wait for an agreed topology epoch and partition ownership
- Load data through the normal client routing path
- Stop, kill, restart, and replace individual nodes
- Trigger or simulate network partitions through an approved test transport or fault-injection layer
- Observe replica progress, leadership/ownership changes, and topology epochs
- Capture logs and metrics from every node

Cluster scenarios must cover:

- Smart routing and gateway/coordinator routing
- Partition pruning
- Scatter/gather and reduce
- Correlated multi-query execution
- Replica reads at each supported consistency level
- Node loss and recovery
- Primary/owner movement
- Stale topology and retry
- Slow and unavailable partitions
- Cancellation and backpressure propagation
- Complete versus explicitly partial results
- Duplicate-response suppression
- Split-brain prevention or defined conflict behavior
- Results equivalent to a single-server reference dataset when the consistency contract requires it

### Integration-test tiers

The suite should be divided into predictable tiers:

| Tier | Runs | Expected contents |
|---|---|---|
| Pull request | Every change | Focused single-server integration tests, affected regression tests, public API conformance, and fast restart checks |
| Main branch | Every merge | Full single-server suite, multi-query concurrency, multi-node happy paths, recovery, and bounded fault tests |
| Nightly | Scheduled | Large datasets, randomized mutations, crash matrix, corruption, cold mmap, topology movement, failover, and longer concurrency tests |
| Release | Release candidate | All tiers plus upgrade/compatibility, security profile, benchmarks, soak tests, and reproducibility checks |

Tests may be tagged by tier, but a feature's primary integration test must run in the pull-request or main-branch tier. Do not hide all meaningful coverage in a rarely run suite.

### Failure diagnostics

An integration-test failure must preserve enough evidence to diagnose it without immediately reproducing the run:

- Test name and unique test/run identity
- Random seed and dataset version
- Server binary version/commit
- Full effective configuration with secrets redacted
- Server stdout/stderr and structured logs
- Client-side request IDs, batch IDs, and query IDs
- Relevant metrics snapshot
- Process exit statuses
- Topology and partition ownership for cluster tests
- Manifest and segment inventory for storage/recovery tests
- Operation timeline and timeout condition

Passing tests should clean disposable artifacts. Failing tests should retain artifacts in a known CI artifact directory with a documented retention policy.

### Flaky-test policy

- Do not automatically retry a failed test and report only the retry as success.
- A retry may collect additional evidence, but the original failure remains visible.
- Fix or quarantine a flaky test promptly with an owner and expiry date.
- Quarantine must not remove all integration coverage for a feature.
- Track flake rate and test duration.
- Random timing, shared mutable data, fixed ports, arbitrary sleeps, and inadequate cleanup are defects to fix.

### Integration-test review checklist

Every code review must ask:

1. Which public behavior changed?
2. Which real-server integration test proves it?
3. Does the test use the public driver/gRPC API?
4. Is the dataset deterministic and sufficient?
5. Is all test-specific state isolated and cleaned?
6. Can the test run concurrently with every other test?
7. Does it cover failure, cancellation, restart, and resource boundaries where applicable?
8. Does it verify mmap, single-server, and cluster behavior where applicable?
9. Will a failure retain actionable diagnostics?
10. Are unit tests being used as a complement rather than a substitute?

## Law 6 — Important features must produce ready-to-use cross-platform builds

After an important feature is implemented and all required tests pass, GitHub Actions must produce installable, verifiable builds from the same tested commit.

A successful source build on one developer machine is not sufficient. Users must be able to download a clearly labeled binary or container image for supported environments without installing Rust or reconstructing the build process.

### Important-feature definition

A change is an important feature when it does one or more of the following:

- Adds or materially changes a public gRPC or driver capability
- Adds a collection, document, index, query, storage, TTL, function, or cluster capability
- Changes a persistent file format, wire format, public ABI, or compatibility contract
- Changes recovery, durability, consistency, security, or authorization behavior
- Changes packaging, configuration, installation, startup, or upgrade behavior
- Produces a material performance or memory improvement intended for users
- Is explicitly labeled `release-impacting` or equivalent by the project owner

Important features merged to the protected main branch must trigger preview artifacts after the required integration workflow succeeds. Stable version tags must produce immutable release artifacts.

### Support levels

Do not describe a target as supported merely because it cross-compiles.

| Level | Meaning | Required evidence |
|---|---|---|
| Tier 1 — Supported | Recommended for production or normal use | Native build, real-server integration suite, mmap/restart tests, packaged artifact, checksums, provenance, SBOM, installation documentation, and release-blocking CI |
| Tier 2 — Preview | Available for evaluation | Build plus native smoke/integration coverage where infrastructure exists; limitations stated; failures may be non-blocking before promotion |
| Tier 3 — Community | Best-effort source compatibility | Documented build instructions; no official binary or support guarantee |

Every downloadable artifact and support document must state its support level. An untested build must never be presented as Tier 1.

### Initial required build matrix

The initial GitHub Actions matrix must produce:

| Environment | Rust target | Package | Initial level |
|---|---|---|---|
| Windows x64 | `x86_64-pc-windows-msvc` | `.zip` | Tier 1 |
| Linux x64, GNU libc | `x86_64-unknown-linux-gnu` | `.tar.gz` | Tier 1 |
| Linux x64, static/portable musl | `x86_64-unknown-linux-musl` | `.tar.gz` | Tier 1 after its native integration suite passes; otherwise clearly labeled Tier 2 |
| Linux container x64 | `linux/amd64` | OCI image | Tier 1 |
| Linux container ARM64 | `linux/arm64` | OCI image under the same multi-platform tag | Tier 1 after native integration tests pass; otherwise Tier 2 |

The next targets to evaluate and promote based on demand are:

- Linux ARM64 GNU: `aarch64-unknown-linux-gnu`
- Linux ARM64 musl: `aarch64-unknown-linux-musl`
- Windows ARM64: `aarch64-pc-windows-msvc`
- macOS ARM64: `aarch64-apple-darwin`
- macOS x64: `x86_64-apple-darwin`

Do not add 32-bit server builds unless a concrete supported deployment requires them and mmap address-space limits are explicitly evaluated.

### Maintaining coverage of popular environments

The project must maintain a versioned platform-support document in the source repository. Review it at least for every minor release and when user or deployment evidence changes.

The review must consider:

- Download counts by operating system and architecture
- Container pulls by architecture
- GitHub issues and user requests
- Design-partner and production deployment environments
- Major cloud VM and Kubernetes node architectures
- GitHub-hosted or approved native runner availability
- Rust target support level and dependency compatibility
- Mmap, filesystem, libc, TLS, and allocator behavior
- Maintenance and CI cost

Promote a popular target to Tier 1 only when:

1. A native or equivalent trustworthy runner is available.
2. The real-server integration suite passes on the target.
3. Mmap, restart, recovery, file locking, compaction, and corruption behavior pass.
4. Installation and upgrade instructions are verified.
5. A release artifact is produced, checksummed, attested, and downloadable.
6. The project has an owner for failures and compatibility.

If native GitHub-hosted runners are unavailable, use approved self-hosted or managed native runners. Emulation and cross-compilation may create preview artifacts but cannot alone establish Tier 1 support.

### GitHub Actions workflow requirements

The source repository must contain reusable GitHub Actions workflows for:

1. Validation
2. Native integration testing
3. Cross-platform packaging
4. Container image building
5. Artifact verification
6. Preview publication
7. Stable release publication

The workflow dependency must be:

```text
format/lint/static checks
  -> unit and component tests
  -> real-server integration tests
  -> platform build and package
  -> install/package smoke test
  -> checksum/SBOM/provenance
  -> publish preview or stable release
```

Publication must not run if a required predecessor fails or is skipped unexpectedly.

GitHub Actions matrix jobs must:

- Name the operating system, architecture, Rust target, libc/runtime, and support tier explicitly.
- Build from a pinned Rust toolchain and committed lockfile.
- Use release mode with a documented optimization/profile configuration.
- Record the commit SHA, semantic version, target triple, compiler version, and enabled features.
- Run on the target environment or a documented equivalent.
- Upload test reports and diagnostic artifacts even when a job fails.
- Use dependency and build caches only as performance optimizations; a cold-cache build must remain valid.
- Avoid publishing artifacts from untrusted pull-request code.
- Use least-privilege workflow permissions.
- Pin third-party actions to reviewed immutable commit SHAs according to the project's supply-chain policy.

### Test-before-publish rule

Release artifacts must come from the exact commit that passed required tests.

- Windows x64 must run the real server and Tier 1 integration tests on a Windows x64 runner.
- Linux x64 GNU must run the real server and Tier 1 integration tests on a Linux x64 GNU environment.
- Linux x64 musl must run at least installation, startup, gRPC, mmap, restart, and recovery tests in a compatible musl environment before Tier 1 promotion.
- Linux ARM64 containers must run native ARM64 server integration tests before Tier 1 promotion.
- A cross-compiled binary that has not run is a preview artifact.
- Do not rebuild different release bits after testing. Promote or publish the tested artifact by digest.

Platform tests must cover:

- Archive extraction
- Executable startup and `--version`
- YAML configuration parsing
- gRPC readiness and a basic create/put/get/query/delete flow
- Mmap file creation and restart
- Clean and forced shutdown recovery
- Dynamic-library/runtime dependency checks
- Paths containing spaces and non-ASCII characters where the platform permits
- IPv4 and IPv6 listener behavior where supported
- Platform-specific file locking, rename, deletion, and mapped-file lifetime behavior

### Portable performance rules

- Tier 1 x64 binaries must use a documented baseline CPU level that runs on the supported hardware range.
- Do not compile the only x64 artifact with AVX2, AVX-512, or a build-runner-specific native CPU setting unless that is the documented minimum CPU.
- Architecture-specific acceleration should use runtime feature detection or separately labeled optimized artifacts.
- Optimized and baseline paths must produce identical results and file formats.
- Linux GNU artifacts must document their minimum supported glibc and kernel versions.
- Linux musl artifacts should minimize runtime dependencies and document any remaining required libraries.
- Platform-specific optimizations must have benchmarks and fallback behavior.

### Mmap and file-format portability

The mmap-native file format must remain deterministic across supported platforms.

- Persistent encoding must not depend on host pointer width, native struct layout, compiler padding, locale, path syntax, or host endianness.
- Windows and Linux builds must agree on magic, version, byte order, checksums, field encodings, and logical identities.
- Platform-specific mapping, flushing, locking, rename, and deletion behavior must remain behind the storage abstraction.
- Compatibility fixtures written on one Tier 1 platform must be readable and queryable on every other Tier 1 platform when the format version claims portability.
- Cross-platform fixture tests must include clean files, boundary values, expired records, array indexes, tombstones, and corrupt/truncated cases.
- An OS-specific format divergence requires an explicit architecture decision and distinct format identity.

### Ready-to-use binary packages

Each binary archive must contain:

- The server executable
- License and third-party notices
- Version and commit information
- A minimal example YAML configuration
- A short platform-specific quickstart
- Supported operating-system/runtime requirements
- Upgrade and file-format compatibility notes
- Checksum or instructions for verifying the release manifest

Artifact names must be unambiguous and machine-readable, for example:

```text
srotara-server-vX.Y.Z-x86_64-pc-windows-msvc.zip
srotara-server-vX.Y.Z-x86_64-unknown-linux-gnu.tar.gz
srotara-server-vX.Y.Z-x86_64-unknown-linux-musl.tar.gz
```

The executable must report version, commit, target, profile, format version, and enabled capabilities through `--version` or an equivalent diagnostics command.

### Multi-platform container images

Publish an OCI image to the approved registry with:

- `linux/amd64`
- `linux/arm64` when its declared support-level tests pass
- One multi-platform manifest/tag that automatically selects the correct architecture
- Immutable digest references
- Semantic-version, major/minor, and approved moving tags
- Non-root execution
- Minimal runtime contents
- Read-only-root-filesystem compatibility
- Declared data, configuration, and temporary-file locations
- Health/readiness configuration
- OCI labels for source, revision, version, license, and documentation

Each architecture image must be tested independently. Successfully assembling a multi-platform manifest does not prove that every referenced image runs.

### Release channels

Use clearly separated channels:

| Channel | Trigger | Purpose |
|---|---|---|
| Pull-request artifacts | Approved workflow for a pull request | Reviewer testing; never presented as a release |
| Preview/edge | Important feature merged to protected main after required tests pass | Ready-to-use evaluation build tied to an immutable commit |
| Release candidate | Versioned prerelease tag | Full release qualification |
| Stable | Protected signed semantic-version tag | Immutable supported release |

Moving tags such as `edge`, `latest`, or `v1` are convenience pointers. Documentation must also expose immutable versions and digests.

### Artifact integrity and supply chain

Every preview intended for users and every stable release must provide:

- SHA-256 checksums in one release manifest
- A software bill of materials in SPDX or CycloneDX format
- GitHub artifact/build provenance attestation where the repository plan supports it
- Container image digest and provenance
- Dependency and vulnerability scan results
- License/notice inventory
- Verification instructions

Stable artifacts should be additionally signed with the project's approved keyless or managed signing process.

Release workflows must use protected environments and least-privilege credentials. A compromised pull request must not be able to publish packages, overwrite stable tags, or obtain release secrets.

### Installation and discovery

To make builds readily usable:

- Link platform downloads directly from the release notes and quickstart.
- Publish a table mapping operating system/architecture to the correct artifact.
- Provide copyable install and startup commands for Windows PowerShell and Linux shells.
- Provide checksum, attestation, and signature verification commands.
- Publish the multi-platform container image and one minimal container command.
- Keep older supported releases discoverable.
- State support tier and minimum platform version beside every download.
- Fail installation scripts safely when an OS/architecture is unknown.

An optional installer script may detect operating system and architecture, select an immutable release artifact, verify its checksum/signature, and install it. It must never silently fall back to an artifact for a different libc, architecture, or support tier.

As adoption grows, evaluate package-manager distribution such as WinGet or Scoop on Windows, Homebrew for developer environments, and native Linux packages. Package-manager publication must promote the same tested release artifacts or reproducible equivalents and must not replace direct archives and container images.

### Release verification

Before publication, a release-verification job must:

1. Download the packaged artifacts rather than using workspace binaries.
2. Verify checksums and provenance.
3. Extract or pull each artifact.
4. Start the packaged server.
5. Execute a driver-based smoke/integration flow.
6. Restart against its created mmap data.
7. Confirm version and target metadata.
8. Check archive contents and runtime dependencies.
9. Verify container health and supported architecture manifests.
10. Produce a machine-readable release manifest.

After publication, a separate smoke job should download from the public release/registry location and repeat the minimal installation flow. Publication is incomplete until this check passes or the release is withdrawn.

### Rollback and retention

- Never replace the bytes of a published immutable version.
- If an artifact is defective, mark the release affected, publish a corrected version, and preserve the audit trail.
- Keep release checksums, SBOMs, provenance, and manifests for at least as long as the release is supported.
- Retain preview artifacts according to a documented policy and keep their commit SHA discoverable.
- Container rollback must be possible through immutable digests.

### Required release report

For every stable release and important-feature preview, report:

- Source commit and version
- Tests and integration tiers passed
- Build matrix and support level per target
- Artifact names, sizes, and SHA-256 digests
- Container architectures and image digest
- SBOM and provenance locations
- Known platform limitations
- File-format and API compatibility
- Installation verification results

### Primary release-engineering references

- [GitHub Actions workflow matrix](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax)
- [GitHub Actions workflow artifacts](https://docs.github.com/en/actions/concepts/workflows-and-actions/workflow-artifacts)
- [GitHub artifact attestations](https://docs.github.com/en/actions/how-tos/secure-your-work/use-artifact-attestations/use-artifact-attestations)
- [Rust platform support](https://doc.rust-lang.org/rustc/platform-support.html)
- [Docker multi-platform builds](https://docs.docker.com/build/building/multi-platform/)

## Required workflow for coding and refactoring tasks

### 1. Establish the contract

- Read the applicable requirements.
- State the invariants and acceptance criteria affected by the task.
- Identify whether the change affects a public API, file format, ABI, or consistency contract.
- Define the real-server integration scenario that will prove the change before implementation begins.
- Decide whether the change is release-impacting and identify the required build targets and artifacts.

### 2. Inspect the current implementation

- Trace the actual read, write, recovery, and error paths before editing.
- Identify concurrency boundaries, allocations, copies, locks, I/O, and mapped-file access.
- Do not infer behavior from names alone.

### 3. Review prior art

- Perform the research required by Law 2.
- Record sources and tradeoffs for material decisions.

### 4. Design for both deployment modes

- Preserve the direct single-server path.
- Complete the cluster and CAP impact analysis from Law 3.
- Reject designs that require a future rewrite of the core storage model without documenting and approving that cost.

### 5. Design mmap-first

- Define or update the mapped layout before building heap representations.
- Specify format versioning, checksums, alignment, bounds, crash boundaries, and compatibility.
- Estimate heap, mapped, resident, read-amplification, and write-amplification costs.

### 6. Implement in small verifiable increments

- Keep transport, catalog, storage, index, query, and cluster responsibilities separated.
- Preserve atomic record/index visibility.
- Add bounds and admission control with the feature, not afterward.
- Add or update the integration test with the implementation.
- Avoid unrelated rewrites.

### 7. Verify

At minimum, run applicable:

- Real-server integration tests through the public driver/gRPC API
- Focused unit tests for low-level algorithms and boundary conditions
- Indexed-query versus full-scan reference-model tests
- Property tests for mutations and index consistency
- Concurrency and cancellation tests
- Crash and recovery fault injection
- Corrupt/truncated mapped-file tests
- Fuzz tests for public and mapped-file parsers
- Before/after benchmarks
- Heap, mmap, resident-memory, and allocation measurements
- Single-server tests
- Cluster simulation or compatibility tests when relevant
- Native build, package, installation, and smoke tests for affected Tier 1 targets

### 8. Report evidence

Every completed coding task must summarize:

- Requirements and invariants satisfied
- Prior art examined and the selected pattern
- Performance measurements or why runtime behavior cannot change
- Single-server behavior
- Cluster/CAP impact
- Mmap-native impact
- Tests and benchmarks run
- Integration-test dataset, isolation strategy, and retained failure evidence
- Cross-platform build matrix, artifact support levels, and release-verification results
- Remaining risks, deferred work, and format/API compatibility notes

## Rust engineering rules

- Use stable Rust unless an accepted decision requires otherwise.
- Keep the hot path allocation-conscious and avoid unnecessary cloning.
- Use typed errors with stable external mappings.
- Use checked conversions and arithmetic for sizes, offsets, timestamps, and identifiers.
- Keep CPU-bound work in dedicated worker pools rather than Tokio executor tasks.
- Prefer explicit ownership and lifetimes over global mutable state.
- Minimize `unsafe`; isolate and fuzz every unsafe parsing/mapping boundary.
- Run formatting, linting, real-server integration tests, focused unit tests, and applicable fuzz/property suites before completion.
- Treat compiler warnings and Clippy warnings as failures unless explicitly allowed with a documented reason.

## Definition of done

A coding or refactoring task is not done until:

1. Behavior matches the applicable requirements and reference model.
2. The selected design is informed by relevant cache/storage-engine prior art.
3. Single-server performance remains first-class.
4. Cluster identities, retries, ordering, and CAP behavior remain viable and explicit.
5. Canonical data and index paths remain mmap-native.
6. Resource use is bounded and observable.
7. Correctness, recovery, corruption, and concurrency tests pass where applicable.
8. Performance-sensitive changes include before/after evidence.
9. Public APIs, ABIs, and file formats are versioned or confirmed unchanged.
10. Documentation and decision records are updated with the code.
11. A real-server integration test exercises the changed public behavior through the driver/gRPC API.
12. Test-specific state is deterministic, parallel-safe, and removed by reliable teardown.
13. Integration-test failures retain sufficient diagnostics to reproduce or explain the failure.
14. An important feature produces tested, ready-to-use Windows x64 and Linux x64 artifacts through GitHub Actions.
15. Supported release targets are represented in the published support matrix and meet their declared integration-test level.
16. Preview or release artifacts include checksums, SBOM, provenance, version metadata, installation instructions, and post-package smoke verification.

## Law 7 — Preserve the SSPL v1.0 licensing decision

The server and core-engine source code are to be distributed under the **Server Side Public License, Version 1 (SSPL v1.0)**, subject to final legal review before the first public distribution.

### Required behavior

- Add the official SSPL v1.0 license text verbatim as `LICENSE` when the source-code repository is created.
- Do not substitute Apache 2.0, MIT, BSD, AGPL, a dual-license grant, or an “or later version” grant without an explicit project-owner decision and legal review.
- Describe this project as **source-available**, not **open source** or **OSI-approved**.
- Identify the project license as `SSPL-1.0` in package, image, release, and repository metadata where the relevant format supports a license identifier.
- Maintain complete third-party license and notice records.
- Run automated dependency-license checks in CI and block dependencies whose terms are incompatible with the project’s intended SSPL v1.0 distribution.
- Learn from other engines only through compatible use of public documentation, published interfaces, clean-room analysis, or appropriately licensed code.
- Treat any proposed license, contributor-license, dependency, packaging, or distribution change as an architecture and legal decision, not a mechanical edit.

This engineering rule records the owner’s licensing direction; it is not legal advice. Public releases, hosted-service obligations, contributor terms, and distribution channels must be reviewed by qualified counsel.

## Exceptions

An engineering law may be overridden only by an explicit project-owner decision recorded in the repository. The exception must state:

- Which rule is being overridden
- Why compliance is currently infeasible
- Measured cost and risk
- Scope and expiration date
- Owner
- Plan to remove or reassess the exception

Convenience, schedule pressure, or “we can optimize/distribute/mmap it later” is not sufficient justification.
