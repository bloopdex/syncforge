# ADR-008 — CDC reads a logical replication slot with peek, and advances it only after the destination commit

*Status: accepted · recorded 2026-12-27*

## Context

Cursor-based incremental sync misses hard deletes and late-committing transactions (docs/guarantees.md). The
v2 roadmap adds change data capture for PostgreSQL. The options from Phase 0 (docs/research/phase-0-research.md
§7) were the streaming replication protocol, wal2json, triggers, and pgoutput read with the SQL slot functions.
Probes on PostgreSQL 18.7 showed:
- `pg_logical_slot_peek_binary_changes` returns pgoutput messages without consuming them;
- `upto_nchanges` stops only at transaction boundaries;
- `pg_replication_slot_advance` moves the slot to an LSN we choose;
- all three work in a read-only session, which keeps the source session read-only;
- values arrive as text formatted under the session's settings (UTC, ISO dates), like the rest of the source.

The probes also showed two things CDC must handle: unchanged TOASTed values arrive as "unchanged" without the
value, and key changes arrive as an old-key tuple plus the new row.

## Decision

- **Transport:** pgoutput (protocol 1, text tuples) through `pg_logical_slot_peek_binary_changes` on an ordinary
  session. There is no replication connection, extension or trigger. A run is a bounded catch-up from the slot,
  so latency is the run interval (`--every`), as for the other modes.
- **Acknowledgement:** the slot is advanced (`pg_replication_slot_advance`) to a position only when the next read
  starts from it, and every read starts from a position the destination has committed. The slot never moves past
  unapplied data. Transactions at or before the checkpoint that a peek returns again are skipped by their commit
  LSN.
- **Atomicity:** a batch is one or more whole source transactions. They are applied in commit order in one
  destination transaction, with the pipeline-level checkpoint scope `@cdc`. The destination contract's `apply`
  takes all bindings, and a batch may mix streams.
- **Snapshot:** the slot is created first; then every stream is copied with full mode from a snapshot taken after
  the slot existed. The log is then applied from the slot's start. The `@cdc` checkpoint records the snapshot's
  progress (`done` streams), so a crash resumes the snapshot rather than restarting it. Per-stream checkpoints
  are cleared when a new slot is created, so a stale full-mode position cannot skip rows.
- **Unchanged TOAST values** are read from the source's current row before the batch is applied (see
  docs/connectors.md for why that converges). Under `REPLICA IDENTITY FULL` they come from the old row instead.
- **Refusals over guesses:** the pipeline stops, naming the cause and remedy, rather than applying something
  approximate. Causes: a missing slot, a slot ahead of the checkpoint, a truncate, a dropped or retyped
  synchronized column, a publication that filters rows or columns, a replica identity that does not carry the key.

## Consequences

- Deletes and every committed change are captured. Source transactions are reproduced as units (unless
  `dead_letter` isolates a record, which can split one).
- The source retains WAL for the slot while SyncForge is not running; operators must schedule runs and remove
  the slot of a retired pipeline (`syncforge drop-slot`).
- Each peek decodes from the slot's confirmed position, so per-batch work is proportional to the batch, not to
  the retained WAL, as long as runs keep up.
- A single huge source transaction is held in memory as one batch.
- Revisit the streaming protocol if a latency target below about one second appears.
