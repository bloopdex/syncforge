# ADR-010 — Streams run concurrently in workers with their own sessions, each stream fenced by its own lock

*Status: accepted · recorded 2026-12-27*

## Context

Until 2.0.0 the engine synchronized a pipeline's streams one after another over one source and one destination
session. The v3 roadmap allowed distributed or parallel execution only if a measurement justified it.
`syncforge-bench headroom` (docs/benchmarks.md, "Parallel headroom") measured:

- four 100k-row tables copied on four threads finished 2.0–3.5× sooner than one after another (local machine and
  both hosted runners, source and destination on one server);
- reading is only 16–22% of a copy, so overlapping one stream's reads with its writes would save at most that;
- nothing measured called for several machines.

Options:
- **Pipelined read/write within a stream** (a reader thread and a bounded channel). Bounded by the read share; it
  also complicates the checkpoint protocol, because a read batch is no longer committed before the next is read.
- **Partitioned copy of one table** (key ranges in parallel). It needs per-partition checkpoints and a merged
  sweep. Not measured yet; deferred until one large table is shown to be the bottleneck.
- **Concurrent streams.** Each stream keeps its exact sequential protocol (ADR-002) in its own worker, so every
  per-stream guarantee holds unchanged. Gain: up to the number of streams.
- **Multiple machines with leases and fencing tokens.** No measured need; a single process already saturates
  the shared server in the measurements.

## Decision

`parallelism: N` (default 1) runs up to N workers in one process for `full` and `incremental` pipelines. The
main session takes the pipeline lock, discovers every stream, checks conflicts and transforms, and prepares the
destination. Each worker then opens its own source and destination sessions through a factory
(`Engine::with_workers`), prepares them, and takes streams in configuration order. The state store is shared
behind a mutex. The report lists streams in configuration order.

**Fencing.** A worker's session cannot hold the pipeline lock (the main session has it), and the main session is
idle while workers run, so it would not notice if it lost the lock. Therefore every stream also has its own lock,
`"<pipeline>:<stream scope>"` (PostgreSQL: `pg_try_advisory_lock(1600082758, hashtext(…))`), taken by the session
that writes it and re-taken on every reconnect (as I7). Sequential runs take the stream locks too. So even if a
second runner gets the pipeline lock while this run's workers are still writing, it is refused on each stream a
worker holds.

Only destinations that declare `Capabilities::parallel_apply` take stream locks and accept `parallelism` above 1.
PostgreSQL does. SQLite does not: it has one writer per file, so it would gain nothing. A pipeline that asks for
parallelism against such a destination is refused before anything is written. `cdc` refuses `parallelism`: one
ordered change log is applied in commit order (ADR-008).

## Consequences

- Throughput for multi-table pipelines measured 4× locally with `parallelism: 4` (benchmarks).
- One more advisory lock per stream per run, held for the session.
- A worker that cannot start (connection refused) stops the others from taking new streams. Streams already
  running finish, and the run fails with that error.
- A single large table is still copied by one worker. Partitioned copy was measured afterwards (benchmarks,
  "Partitioned copy of one table"): about 2× on Linux in most rounds, inconsistent on Windows. It is not built,
  because it needs bounded source reads and per-range checkpoints.
- Connections per run: 2 × N (source and destination), plus the main pair.
