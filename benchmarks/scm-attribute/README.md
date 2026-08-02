# PostgreSQL versus Srotara SCM reference benchmark

This benchmark creates matching ten-year calendar and 100,000-item member datasets in
PostgreSQL and Srotara, verifies that both return the same records, and measures:

- primary-key retrieval;
- exact string-index lookup;
- inclusive numeric/date range lookup;
- a separately labeled 256-lookup planning-screen scenario.

Every exact query parameter and planning-screen batch is executed once before measurement. Srotara
is started with four Tokio worker threads, affinity to four logical CPUs, and a Windows Job
Object hard process-memory limit of 16 GiB. PostgreSQL and Srotara both run on loopback. PostgreSQL
uses persistent connections, bound parameters, analyzed tables, and equivalent B-tree indexes.

From PowerShell at the repository root:

```powershell
.\benchmarks\scm-attribute\run.ps1 -PostgresPassword '<password>'
```

The default database connection is `postgresql://postgres@127.0.0.1:5432/postgres`. Override it
with `SROTARA_SCM_POSTGRES_DSN`. Results and resumable ingestion state are written under
`artifacts/scm-attribute/`. The item load is intentionally large and can be resumed without
recreating completed data. Use `-Reset` only when the benchmark-owned PostgreSQL schema and
Srotara data directory should be rebuilt.

The benchmark does not promise that Srotara wins every isolated lookup. Its output distinguishes
engine latency from the round-trip reduction provided by correlated batches.

## Native application comparison

`scm-native-compare` applies the production client pattern to both systems from one Tokio process.
It creates one persistent Srotara HTTP/2 channel and one persistent PostgreSQL connection per
worker, prepares all SQL before measurement, decodes every response inside the timed interval, and
uses bounded closed-loop concurrency. Connection establishment and preparation are excluded.

The native comparison measures:

- one item primary-key retrieval;
- one unique item-code string-index retrieval;
- one 100-row assortment-rank range retrieval;
- one planning screen containing 256 item keys, using Srotara `BatchGetDocuments`, 256 sequential
  prepared PostgreSQL lookups, and one set-based PostgreSQL `ANY(bigint[])` query.

Run the complete reproducible workflow, including dataset verification, Srotara restart, five
measured repetitions, and automatic server shutdown:

```powershell
.\benchmarks\scm-attribute\run-native.ps1 -PostgresPassword '<password>'
```

The default output is `artifacts/scm-attribute/native-results.json`. Windows results are diagnostic;
the same command must be run on the declared Linux 4-core/16-GB reference host before publishing a
performance claim.

The orchestrator constrains Srotara to four logical CPUs and 16 GiB. It does not change the
machine-wide PostgreSQL service's CPU affinity or memory configuration, so the Windows comparison
is an application-path diagnostic rather than an equal-resource server efficiency claim.
