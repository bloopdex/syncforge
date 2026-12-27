# ADR-005 — Bytewise key order, read through server-side cursors

*Status: accepted · recorded 2026-12-27*

## Context

Keyset paging, delete sweeps and reconciliation all merge two key-ordered streams, so every connector must agree
on the order. Database collations differ (locale vs bytewise, PostgreSQL vs SQLite), and enum types order by
declaration. The first implementation paged with `WHERE key > $last ORDER BY key COLLATE "C" LIMIT n`. For text
keys the primary key index (default collation) cannot serve that order, so each page sorted the remaining table:
quadratic time, 95 s for 1M rows (finding P1, docs/benchmarks.md).

## Decision

- Canonical key order is bytewise: text keys are ordered as `(expr)::text COLLATE "C"` in PostgreSQL (the cast
  also makes enum keys work; it is a no-op relabel for text, so a `COLLATE "C"` index is still used) and `BINARY`
  in SQLite. Ordered scans verify the order they receive and fail on a violation.
- Ordered reads use one server-side cursor per stream per run (`DECLARE … NO SCROLL CURSOR` in a
  `REPEATABLE READ READ ONLY` transaction) and `FETCH` per batch. The cursor is reused only when the engine
  continues exactly where the last batch stopped; otherwise it is declared again from the requested position.
  Destination scans use a separate read-only session.

## Consequences

- One sort per run instead of one per page: the 1M-row text-key copy went from 95.1 s to 14.7 s. Integer keys were
  unchanged. Reconciliation is about 6% slower (text protocol), an accepted cost.
- A full copy reads a consistent snapshot. The read transaction holds back vacuum on the source while a stream is
  copied, which is documented for operators.
- Restart and retry semantics are unchanged because positions, not cursors, are the source of truth.
