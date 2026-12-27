# SyncForge Architecture

This document describes the system **as implemented in the current release**. Everything described here is built;
ideas assessed and not built are listed in `docs/project/MAINTENANCE.md`. Design rationale lives in `docs/adr/`, the research behind it in
`docs/research/phase-0-research.md`, and the user-facing promises in `docs/guarantees.md`.

## 1. Vocabulary

| Term | Meaning |
|---|---|
| **Pipeline** | A named, configured synchronization: one source, one destination, a mode, a list of streams |
| **Stream** | One table inside a pipeline, mapped to one destination table. Its *scope* is the destination name |
| **Record** | A row in the canonical model: ordered column values; the key is a subset of them |
| **Change** | `Upsert` or `Delete` of one record |
| **Batch** | An ordered list of changes plus the checkpoint that is valid once all of them are applied |
| **Checkpoint** | The source position up to which a stream is durably applied (per stream) |
| **Run** | One execution of a pipeline, recorded in the execution history |
| **Reconciliation** | An independent, row-by-row comparison of source and destination contents |

## 2. Components and dependency direction

```
            ┌──────────────── syncforge-cli (binary `syncforge`) ───────────────┐
            │  config loading · commands · output · connector registry          │
            └───────────┬─────────────────────────────┬────────────────────────┘
                        │                             │
              ┌─────────▼─────────┐        ┌──────────▼──────────────┐
              │  syncforge-state  │        │ connector crates        │
              │  SQLite: runs,    │        │ syncforge-postgres      │
              │  checkpoints,     │        │   (source, destination) │
              │  dead letters,    │        │ syncforge-sqlite        │
              │  reconciliations  │        │   (destination)         │
              └─────────┬─────────┘        └──────────┬──────────────┘
                        │ implements StateStore       │ implement Source / Destination
                        ▼                             ▼
              ┌──────────────────────── syncforge-core ───────────────────────┐
              │ model (Value, Record, Change, Schema, Key)                    │
              │ connector contract (Source, Destination, Capabilities)        │
              │ engine (run loop, checkpoint protocol, retry, isolation)      │
              │ reconcile (ordered merge) · config · errors · secrets · log   │
              │ failpoints (fault injection driven by SYNCFORGE_FAILPOINT)    │
              └───────────────────────────────────────────────────────────────┘
```

`syncforge-core` has no database dependency. Connectors depend on core; core never depends on connectors. The
CLI is the only crate that knows every connector (a static registry: `kind` → constructor).
`syncforge-testkit` (throwaway PostgreSQL clusters) and `syncforge-bench` are development-only.

## 3. Canonical model

- `Value`: `Null | Bool | Int(i64) | Float(f64) | Decimal(String) | Text | Bytes | Date | Time | Timestamp |
  TimestampTz | Uuid | Json | Other{type_name, text}`. Temporal values are ISO-8601 text in UTC as the database
  renders it (PostgreSQL sessions are pinned to `TimeZone=UTC`, `DateStyle=ISO`), decimals keep their exact digits, floats
  are read with `extra_float_digits=3` (round-trip exact). There is no lossy conversion anywhere in the model.
- `Schema`: the stream's columns (name, logical type, nullability, native type) and key column indexes, with a
  fingerprint.
- `Key`: the key values; its canonical order is the order every connector must agree on. Text keys compare
  **bytewise** (`COLLATE "C"` in PostgreSQL, `BINARY` in SQLite) so that sources and destinations with different
  collations still agree.
- `Position`: an opaque, connector-defined checkpoint serialized as JSON. Shapes in use:
  - full mode (engine-level): `{"phase":"copy","epoch":3,"source":{"after":[42]}}`,
    `{"phase":"sweep","epoch":3,"after":[17]}`, `{"phase":"complete","epoch":3}`
  - incremental mode (PostgreSQL source): `{"cursor":"2026-12-27T10:00:00Z","key":[17]}`

## 4. Execution model

Per stream, the engine (`core::engine`) runs:

```
checkpoint ← resolve(destination.read_checkpoint, state.checkpoint)   §4.2
loop:
    batch ← source.read(stream, checkpoint, batch_size)        read-only on the source
    if batch empty: done
    destination.apply(transform(batch.changes), batch.next)    data + checkpoint in ONE transaction
        ↳ invalid record: bisect the batch, apply the valid part, dead-letter or stop (on_invalid)
    state.save_checkpoint(stream, batch.next)                  mirror; the destination copy is authoritative
    checkpoint ← batch.next
```

Full mode wraps this in phases: **copy** (keyset scan of the whole source, upserting) → **sweep** (only with
`delete_missing: true`: merge destination keys against source keys and delete the extras) → **complete**. A run
that starts on a `complete` checkpoint begins a new epoch from the start; a run that starts mid-phase resumes
exactly there. Unchanged rows are not rewritten (`IS DISTINCT FROM` guard).

CDC mode runs per pipeline, not per stream, under one checkpoint scope `@cdc` ([ADR-008](adr/008-cdc-with-peek-and-advance.md)):

```
no @cdc checkpoint: clear stream checkpoints; source.cdc_start → slot created, start LSN
snapshot phase:     each stream not yet in `done` → full-mode copy (+ sweep); @cdc records it as done
stream phase loop:
    batch ← source.cdc_read(from, limit)     advance slot to `from` (committed), peek whole transactions after it
    destination.apply(bindings, batch.changes, @cdc ← batch.next)   all streams, ONE transaction
```

`Destination::apply` takes every stream binding of the pipeline; `Change::stream` indexes them, so one batch can
mix streams. Full and incremental batches carry one stream.

With `parallelism: N` above 1 (`full` and `incremental`; [ADR-010](adr/010-concurrent-streams-with-per-stream-locks.md)), the
main session locks, discovers, checks and prepares as above, then up to N workers (threads) take streams in
configuration order. Each worker has its own source and destination sessions, opened by the factory given to
`Engine::with_workers`, and runs the per-stream loop above unchanged; the state store is shared behind a mutex.
Every stream is also guarded by its own destination lock (I7), in sequential runs too.

Transforms (`core::transform`, configured per stream) sit between the two: each upsert is filtered (a rejected
row becomes a delete of its key), masked and renamed. The destination is prepared and written with the
transformed binding; the source is read with the original one. Reconciliation applies the same transform to the
source side.

Retries: `Connection` and `Timeout` errors are retried with capped exponential backoff and jitter
(`retry.max_attempts`, default 5). Before retrying an apply whose commit outcome is unknown (the connection broke
during `COMMIT`), the engine re-reads the destination checkpoint: if the batch committed, it moves on instead of
re-applying.

### 4.1 Invariants

| Id | Invariant | Enforced by (v1) |
|---|---|---|
| I1 | Nothing is acknowledged to the source before the destination committed it | `full`/`incremental` read only (nothing to acknowledge); `cdc` advances the replication slot only to a position the destination checkpoint holds ([ADR-008](adr/008-cdc-with-peek-and-advance.md)) |
| I2 | A checkpoint never advances past a change that has not been durably applied | Checkpoint written in the destination transaction; state store written only after the commit |
| I3 | A replayed batch has no additional effect | Upsert/delete by key; identical rows not rewritten; crash tests at every protocol step |
| I4 | Invalid records are never dropped silently | `on_invalid: fail` (default) stops; `dead_letter` records key + reason; both counted in the run |
| I5 | Conflicts are never resolved silently | One-way pipelines treat the destination as a replica by default (`on_conflict: overwrite`); with `fail` or `dead_letter`, edits to rows SyncForge wrote are detected against stored row hashes (ADR-009). With `on_conflict: latest` (and in bidirectional pairs) the later commit wins by an explicit rule that both sides apply alike, deletes win, and every left-out change is counted as `superseded` (ADR-011) |
| I6 | Credentials never appear in logs, errors, state or history | `Secret` with redacted `Debug`/`Display`; passwords only from env/file; URL passwords refused; PostgreSQL `DETAIL` never copied into messages; leak tests |
| I7 | Only one runner applies a given pipeline at a time, and only one session writes a given stream | PostgreSQL: session advisory locks for the pipeline and for each stream (`<pipeline>:<scope>`), re-taken on every reconnect; SQLite: OS file lock. A second runner exits with code 4 (pipeline) or fails the stream (stream lock) |

### 4.2 Recovery

On start, for every stream: read the destination checkpoint and the state-store checkpoint.

- They agree → continue.
- They differ → **the destination wins** and the state store is repaired (a crash happened after the destination
  commit but before the state write). Counted as `recovered_checkpoints`.
- The destination has *no* checkpoint but the state store has one → the run stops with a `State` error (the
  destination was reset or replaced) unless `--resync` is given. SyncForge never guesses.
- The state file is missing → recreated; checkpoints come back from the destination.
- The state file is corrupt or from a newer version → refused with a named error; it is never overwritten.

Runs left in `running` by a crash are closed as `failed` ("abandoned") when the next run starts.

## 5. Modes

| Mode | Reads | Sees deletes | Guarantee (into PostgreSQL or SQLite) |
|---|---|---|---|
| `full` | Keyset scan through one server-side cursor per run | Yes, with `delete_missing: true` | Each batch applied exactly once; after a completed run the destination equals the source snapshot |
| `incremental` | `(cursor, key) > checkpoint`, minus a `lookback` window | Only through `soft_delete_column` | Each batch applied exactly once; rows that commit later than `lookback` behind newer rows can be missed — `reconcile` detects it |
| `cdc` | Snapshot of every stream (full mode), then pgoutput changes peeked from a logical replication slot | Yes | Whole source transactions applied atomically in commit order, under one pipeline-level checkpoint (`@cdc`); slot advanced only after the commit |

## 6. State store (`syncforge-state`)

One SQLite file (WAL, `synchronous=FULL`, mode 0600 on Unix), schema-versioned with forward-only migrations and
an integrity check on open. Tables: `meta`, `runs`, `checkpoints`, `dead_letters`, `reconciliations`, `stream_columns` (each stream's last-synchronized columns and types, for schema-change detection). The state
store is a *mirror and a history*: with a PostgreSQL or SQLite destination, losing it loses history, not
correctness.

## 7. Error model

`core::Error { kind, message, hint }` with `kind ∈ {Config, Connection, Auth, Timeout, Database, Schema,
InvalidRecord, Conflict, State, Locked, Internal}`. PostgreSQL SQLSTATEs map as: class 08, 40001, 40P01, 53300,
57P01–03 → `Connection`; 57014 → `Timeout`; class 28, 42501 → `Auth`; classes 22, 23 → `InvalidRecord`; 42P01,
42703, 42704, 3F000 → `Schema`. Only `Connection` and `Timeout` are retried. Messages never include row values or
credentials; keys of rejected records go to the dead-letter table, not to logs.

## 8. Observability

- Structured logs on stderr, text or JSON lines (`--log-format json`); every line carries `pipeline`, `run` and,
  where relevant, `stream`.
- Execution history (`syncforge history`), per-stream checkpoints (`syncforge status`), dead letters
  (`syncforge dead-letters`), reconciliation reports.
- Per-run counters: `records_read`, `upserted`, `deleted`, `dead_lettered`, `batches`, `retries`,
  `recovered_checkpoints`, `superseded`, plus duration.
- `syncforge serve` (ADR-012): the token-guarded management API with Prometheus metrics read from the state
  store ([api](api.md)).
