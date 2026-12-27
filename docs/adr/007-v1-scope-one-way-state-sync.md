# ADR-007 — v1 is one-way state synchronization; reconciliation is a full ordered comparison

*Status: accepted · recorded 2026-12-27*

## Context

The roadmap spans snapshot and cursor sync (v1), CDC, transforms and conflict policies (v2), parallelism (v3), and
bidirectional sync (v4). Shipping everything at once would leave every guarantee half-tested. The research also
proposed reconciliation with bucket digests, which reduce transfer, before exact-key drill-down.

## Decision

- v1 copies table *states* one way: PostgreSQL → PostgreSQL or SQLite, in `full` and `incremental` modes. The
  destination is a replica, so there are no conflicts to resolve in v1. Conflict detection, with the default policy
  `manual` (never a silent overwrite), arrives with the features that can produce conflicts.
- Reconciliation is a streaming, key-ordered merge of both sides that compares every synchronized column of every
  row. Bucket digests are deferred until a measurement shows the transfer cost matters (v3 candidate).

## Consequences

- Every v1 guarantee is backed by tests, and the limits (hard deletes in incremental mode, late commits outside the
  lookback window, per-stream commits) are documented in docs/guarantees.md.
- Reconciliation reads both tables fully: about 100k rows/s on the benchmark machine. That is acceptable for the
  target scale and is measured in docs/benchmarks.md.
