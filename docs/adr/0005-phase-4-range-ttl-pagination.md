# ADR 0005: Phase 4 Range Runs, Expiration, and Pagination

- Status: accepted for Phase 4
- Date: 2026-07-25

## Context

Phase 4 needs ordered numeric/date/timestamp lookup without heap reconstruction, immediate logical
TTL visibility, typed post-index predicates, and deterministic pages. The cache remains
single-writer per collection in this phase; cluster fan-out and snapshot versioning remain later
work.

## Prior art

- Lucene point values use a block KD-tree and expose inclusive packed-value range intersection.
  Srotara V1 adopts its ordered encoded-value principle while starting with simpler sorted
  `(value, document_id)` generation runs.
- Redis stores expiration as absolute time and combines passive visibility checks with active
  cleanup. Srotara uses the same separation: every read enforces absolute expiration, while a
  bounded background pass writes ordinary tombstones.
- Elasticsearch `search_after` carries the last stable sort value rather than retaining server
  cursor state. Srotara uses collection-local `document_id ASC` as its V1 stable sort and binds the
  cursor to collection, schema, query, and projection.

Primary references:

- <https://lucene.apache.org/core/9_0_0/core/org/apache/lucene/index/PointValues.html>
- <https://redis.io/docs/latest/commands/expire/>
- <https://www.elastic.co/docs/reference/elasticsearch/rest-apis/paginate-search-results>

## Decision

Signed integers, dates, timestamps, and scaled decimals are sign-bit-flipped and stored
big-significance-first. Binary64 values use the standard sortable transform: positive values flip
the sign bit and negative values invert all bits. `-0` normalizes to `0`, infinities are ordered,
and indexed NaN is rejected.

Each sealed generation publishes a fixed-width mapped range run sorted by field, value type,
sortable value, and document ID. The active generation appends deduplicated add/remove markers to a
bounded mmap delta. Markers eliminate prior active values immediately. Older immutable-generation
candidates can remain physically stale: every result is checked against the current primary record
and the complete predicate, and Phase 6 compaction removes stale index entries.

Residual predicates are admitted only when the expression also has an equality or range index
anchor. Candidate set operations run first; typed residual evaluation runs during authoritative
record validation.

Every cursor is URL-safe base64 over magic, collection UUID, schema version, a SHA-256 query and
projection fingerprint, and the last document ID, followed by a SHA-256 integrity checksum. It is
stateless and best-effort under concurrent mutation. Invalid, tampered, or cross-query cursors fail
with `CURSOR_INVALID`.

TTL is stored as an absolute UTC microsecond value in record and primary metadata. A monotonic
process-local wall-clock floor prevents backward clock movement from making an expired record
visible again. Reads filter immediately. At most once per second per collection, background
maintenance scans a bounded number of newest primary keys and emits up to 1,024 tombstones;
physical generation reclamation remains Phase 6.

## Consequences

- Selective range queries binary-seek immutable mmaps and never decode preceding values.
- Array fields create one index entry per distinct element and return one document identity.
- Stateless cursors require no server-side session table and remain safe to reject after query or
  schema changes.
- Wide ranges and complements can still create large candidate sets, so the ten-million candidate
  ceiling remains mandatory.
- SHA-256 cursor integrity is corruption/tamper detection, not authentication. A future public
  untrusted deployment may add an operator-managed HMAC key without changing query semantics.
