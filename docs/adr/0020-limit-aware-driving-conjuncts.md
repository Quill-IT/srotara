# ADR 0020: Limit-aware driving conjuncts

- Status: Accepted
- Date: 2026-08-23

## Problem and workload

Srotara previously materialized every indexed child of an `AND`, converted each posting/range into
an adaptive candidate set, sorted those sets by size, and intersected them before validating current
records. This is appropriate for large result sets, but wasteful for a small limit when one child
is already selective. A query combining a 50-document term with a 50,000-document term and
requesting one result still decoded and materialized both.

After the mutable posting-chain optimization, that active-generation query achieved a five-process
median of 1,379 queries/s with 1.056 ms p99. The change must preserve complete Boolean semantics,
deterministic document-ID ordering and cursors, stale-posting rejection, residual/custom predicates,
negation, candidate bounds, and the full-intersection path for large result requests.

## Prior art

### Redis Search

Redis Search builds a tree of posting/filter iterators and evaluates the root one match at a time.
The result-processing chain stops after the required top results, and intersection children can be
ordered by estimated result size. This minimizes intermediate allocation and work not needed for
the requested result.

- [Redis Search internal design](https://redis.io/docs/latest/develop/interact/search-and-query/administration/design/)
- [Redis Search technical overview](https://redis.io/docs/latest/develop/ai/search-and-query/administration/overview/)

Srotara adopts demand-sensitive planning and cardinality-ordered conjuncts. It does not yet replace
all candidate representations with borrowed posting iterators because generation merging, cursor
ordering, and mapped corruption errors need an explicit iterator contract.

### Apache Lucene

Lucene's `ScorerSupplier` exposes an estimated cost and receives the lead iterator cost when
constructing a scorer. This lets conjunction implementations adapt work to how often a clause is
expected to drive or be probed, instead of treating every clause as a complete materialization.

- [Lucene ScorerSupplier](https://lucene.apache.org/core/10_1_0/core/org/apache/lucene/search/ScorerSupplier.html)
- [Lucene PostingsEnum](https://lucene.apache.org/core/10_4_0/core/org/apache/lucene/index/PostingsEnum.html)

The relevant pattern is selecting a low-cost lead source and deferring other checks. Srotara uses
the authoritative record predicate as its second phase, which also rejects stale secondary entries.

## Decision

Use a limit-aware driving conjunct for selective `AND` expressions:

1. Read equality posting counts and mutable range overlapping-block spans without decoding their
   candidates. Immutable equality/range estimates already use mapped cardinality metadata and
   bounded ordinal spans.
2. Sort `AND` children by their safe upper-bound estimate.
3. When `requested_limit * 8 <= smallest_estimate`, materialize only the smallest child as a
   driving candidate superset. Defer every remaining conjunct to the existing full expression
   evaluation on the current authoritative record.
4. Otherwise, retain exact candidate-set intersection. This protects large-result workloads where
   reducing document loads is more valuable than avoiding another posting decode.
5. Preserve union of every `OR` branch. Disable driving approximations beneath `NOT`, because
   complementing a candidate superset could remove true results.
6. Continue sorting/deduplicating partition-local candidates, applying cursors, resolving current
   primary versions, checking visibility/expiration, and evaluating the complete expression before
   projection.

The factor of eight is a conservative P0 crossover: it requires enough estimated candidates per
requested result to amortize authoritative validation. It is deterministic, overflow-safe, and can
be replaced by a measured adaptive cost model later. Explain output identifies the
`limit-aware-driving-index/boolean-set` stage and reports generated superset candidates plus exact
validated/returned counts.

## Correctness argument

For `A AND B`, every true result is a member of both `A` and `B`, so candidates from either child
alone are a safe superset of the conjunction. Evaluating the complete compiled expression on the
current record removes false positives. The same approximation is safe inside an `OR` branch when
all branches are still unioned. It is not safe beneath negation, so that path remains exact.

No posting is truncated at the request limit. Candidate and custom-predicate limits still apply,
and cursor ordering remains stable because the selected driving candidate set is fully ordered
before validation.

## Rejected alternatives

- **Always intersect every indexed child:** exact at candidate generation but performs measured
  unnecessary work for small limits.
- **Always use one driving child:** can force excessive record loading for large requested result
  sets or poorly correlated predicates.
- **Stop decoding a posting after `limit` entries:** can miss lower document IDs across generations,
  stale entries, Boolean matches, or later valid rows and would break cursors.
- **Use a driving superset beneath `NOT`:** complementing a superset creates a subset and can cause
  false negatives.
- **Implement a fully borrowed iterator tree in the same change:** promising, but error propagation,
  mapped lifetimes, generation merging, cancellation, and cluster reducer backpressure deserve a
  separate verified design.

## Verification

- Engine tests cover adaptive candidate representations, replacements, deletion, sealing,
  compaction, and restart.
- The public equality integration test now runs the same two-index `AND` with a full limit and a
  limit of one. It proves identical Boolean correctness and fewer immutable posting lookups for the
  small-limit plan.
- Existing real-server tests cover nested `AND`/`OR`/`NOT`, arrays, nulls, residuals, stale postings,
  pagination/cursors, TTL, and restart.
- Five fresh-process active-generation runs improved the selective limit-one `AND` from 1,379 to
  214,009 queries/s (+15,425%); p50 fell from 0.708 ms to 4.6 microseconds (-99.3%), p95 from
  0.848 ms to 4.8 microseconds (-99.4%), p99 from 1.056 ms to 5.1 microseconds (-99.5%), and p99.9
  from 1.289 ms to 9.7 microseconds (-99.2%).
- A separate five-process all-50-results control kept exact intersection. Median throughput changed
  from 1,170 to 1,252 queries/s (+7.0%) and p99 from 1.026 to 0.973 ms (-5.1%); no latency or
  throughput regression was observed.
- Mapped bytes were unchanged at 570,425,344. Sampled median peak working set in the paired
  limit-one process runs changed by less than 0.1%.

These Windows measurements are local warm-mapping diagnostics, not release claims. Linux
warm/cold, randomized correlation, allocator, page-fault, I/O, mixed write/maintenance, and
concurrent multi-query benchmarks remain release requirements.

## Single-server and cluster impact

The single-server fast path remains a direct local mapped lookup under one collection-state read.
Small-limit conjunctions now avoid non-driving index reads and candidate allocations; large-limit
queries preserve the adaptive tree/Roaring intersection path.

Collection, partition, document, generation, schema, commit, and cursor identities are unchanged.
Each cluster partition applies the same deterministic local threshold and still returns exact rows
after full-record validation. The coordinator's ordering, deduplication, limit, completeness,
retry, replica-freshness, failover, and CAP contracts are unchanged.
