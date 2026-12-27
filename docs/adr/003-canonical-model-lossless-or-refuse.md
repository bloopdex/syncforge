# ADR-003 — A lossless canonical model: convert exactly or refuse

*Status: accepted · recorded 2026-12-27*

## Context

Sync tools commonly lose information silently: decimals through floats, timestamps through local time zones,
JSON `null` collapsing into SQL `NULL`, SQLite affinities rounding numerics. Users notice months later, if ever.

## Decision

Every value passes through one canonical `Value` type that carries exact representations: decimal digits as
text, floats round-trip exact (`extra_float_digits=3`), temporal values as ISO-8601 text with sessions pinned to
UTC, bytes as bytes, and JSON as parsed JSON distinct from SQL `NULL`. A destination that cannot store a value
faithfully is refused *before* the first write, with the column and the fix (e.g. SQLite `REAL` for a decimal,
`NaN` into SQLite). Values are never coerced.

## Consequences

- Some destination schemas are rejected that other tools would accept "mostly working". The error explains
  exactly what to change.
- Reconciliation can compare canonical values exactly, with no tolerance thresholds.
- Found and fixed through this rule: JSON `null` was written as SQL `NULL` (defect D1).
