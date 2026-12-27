# ADR-009 — Conflicts are detected against a hash of the row SyncForge last wrote, kept in the destination

*Status: accepted · recorded 2026-12-27*

## Context

A one-way pipeline treats the destination as a replica: by default each change overwrites the destination row.
When people or other systems also write to the destination, that overwrite can silently destroy their edit. To
refuse that, SyncForge must tell "the destination row is what SyncForge last wrote" apart from "someone changed
it since".

Options:
- **Compare with the previous source row** (CDC old tuples). This works only for CDC with `REPLICA IDENTITY
  FULL`, and it compares against the source, not against what was written after transforms.
- **Destination timestamps or `xmin`.** These are engine-specific, and they cannot tell SyncForge's own writes
  apart from other writes without extra bookkeeping.
- **A hash of the last-written row, stored in the destination.** It is portable and compares exactly what was
  written, transforms included. It can be read and updated in the same transaction as the data, so it is never
  out of step with it. It is also the "base" version that bidirectional sync (v4) needs for three-way
  comparison.

## Decision

- Per stream, `on_conflict: overwrite` (default; v1 behavior), `fail` or `dead_letter`. Detection is opt-in
  because it costs a lookup and a bookkeeping write per row.
- With detection on, the destination keeps `(pipeline, scope, key hash) → row hash` (BLAKE3 of the canonical
  encoding of the written row). It keeps it in `syncforge.row_hashes` (PostgreSQL) or `_syncforge_row_hashes`
  (SQLite), and writes it in the batch's transaction.
- Inside that transaction, before each set-based statement, the destination locks and reads the current rows of
  the segment's keys and their stored hashes, then applies these rules (`H` = stored hash, `D` = current row,
  `C` = incoming change):

  | Stored `H` | Current `D` | Verdict |
  |---|---|---|
  | none | absent | apply |
  | none | present | apply and start tracking. Rows written before detection was enabled, or after a resync, are *adopted* |
  | some | hash(D) = H | apply (unchanged since SyncForge wrote it) |
  | some | absent | upsert: **conflict** (deleted in the destination); delete: apply |
  | some | hash(D) ≠ H | **conflict**, unless `C` is an upsert whose row already equals `D` (the edit converged) |

- On a conflict the transaction is rolled back. `fail` stops the stream with a `conflict` error naming the key
  hash. `dead_letter` isolates the change by the existing bisection: it records the key and the reason, leaves
  the destination row as it is, and lets the rest of the batch commit.
- `run --resync` forgets the stream's row hashes along with its checkpoint, so a deliberate resynchronization
  re-adopts every row.
- The engine refuses `on_conflict` other than `overwrite` when the destination lacks the `conflict_detection`
  capability.

## Consequences

- Edits to tracked rows are never overwritten silently when detection is on. Rows SyncForge has not yet written
  are adopted. That is a documented gap, not a silent one, and `reconcile` still shows differences.
- With `dead_letter`, a conflicted row keeps conflicting on later changes until someone resolves it, by
  reverting the destination edit or by `--resync`. Its dead letters say so.
- Cost: one keyed lookup per segment, plus one bookkeeping row per written row. Measured in docs/benchmarks.md.
- The row-hash table is the base state for v4 bidirectional conflict handling.
