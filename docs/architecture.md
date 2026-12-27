# SyncForge Architecture

This document describes the system as implemented. Design rationale lives in `docs/adr/`; the research behind it
in `docs/research/phase-0-research.md`.

## 1. Vocabulary

| Term | Meaning |
|---|---|
| **Pipeline** | A named, configured synchronization: one source, one destination, a mode, a list of streams |
| **Stream** | One table (or collection/endpoint) inside a pipeline, mapped to one destination object |
| **Record** | A row in the canonical model: ordered column values plus the key |
| **Change** | An operation on a record: `Upsert` or `Delete`, with the source position it came from |
| **Batch** | An ordered list of changes plus the checkpoint that is valid after all of them are applied |
| **Checkpoint** | The source position up to which a stream is durably applied (per stream) |
| **Run** | One execution of a pipeline (recorded in execution history) |
| **Reconciliation** | An independent comparison of source and destination contents |

## 2. Components and dependency direction

```
            ┌──────────────── syncforge-cli (binary `syncforge`) ────────────────┐
            │  config loading · commands · output · REST API (v4)                │
            └───────────┬─────────────────────────────┬─────────────────────────┘
                        │                             │
              ┌─────────▼─────────┐        ┌──────────▼──────────┐
              │  syncforge-state  │        │ connector crates    │
              │  SQLite: runs,    │        │ postgres · sqlite · │
              │  checkpoints,     │        │ http                │
              │  dead letters,    │        └──────────┬──────────┘
              │  conflicts, leases│                   │ implement traits
              └─────────┬─────────┘                   │
                        │ implements StateStore       │
                        ▼                             ▼
              ┌──────────────────────── syncforge-core ───────────────────────┐
              │ model (Value, Record, Change, Schema, Key, Position)          │
              │ connector contract (Source, Destination, capabilities)        │
              │ engine (planner, executor, checkpoint protocol, retry)        │
              │ transform · conflict · reconcile · config model · errors      │
              │ failpoints (test-only fault injection)                        │
              └────────────────────────────────────────────────────────────────┘
```

`syncforge-core` has no database dependency. Connectors depend on core; core never depends on connectors. The
CLI is the only crate that knows every connector (a static registry: `kind` → constructor).

## 3. Canonical model

- `Value`: `Null | Bool | Int(i64) | Float(f64) | Decimal(String) | Text | Bytes | Date | Time | Timestamp |
  TimestampTz | Uuid | Json | Other{type, text}`. Temporal values are carried as validated ISO-8601 text in UTC
  (PostgreSQL sessions are pinned to `TimeZone=UTC, DateStyle=ISO`) — no lossy float/calendar conversion.
  `Decimal` keeps the exact decimal string.
- `Record`: column names (shared per stream schema) + values. `Key`: the subset of values forming the
  destination key, with a canonical byte encoding used for hashing and ordering of bookkeeping.
- `Position`: an opaque, connector-defined, totally ordered checkpoint value serialized as JSON. Examples:
  `{"mode":"snapshot","after":[42]}`, `{"mode":"incremental","cursor":"2026-…","key":[17]}`,
  `{"mode":"cdc","lsn":"0/189B7E8"}`.

## 4. Execution model

Per stream, the engine runs this loop (`core::engine::Executor`):

```
checkpoint ← destination.read_checkpoint(stream)   (authoritative for transactional destinations)
           ∨ state.read_checkpoint(stream)         (authoritative for non-transactional destinations)
loop:
    batch ← source.read(stream, checkpoint, limit)          — no side effects on the source
    if batch empty: break (or sleep in continuous mode)
    changes ← transform(batch)  → invalid records → dead letters (policy)
    destination.apply(stream, changes, batch.next_checkpoint)   — atomic where supported
    state.record_progress(stream, batch.next_checkpoint, counts)
    source.acknowledge(stream, batch.next_checkpoint)       — e.g. advance a replication slot
    checkpoint ← batch.next_checkpoint
```

### 4.1 Invariants

| Id | Invariant | Enforced by |
|---|---|---|
| I1 | No change acknowledged to the source (slot advanced) before the destination has committed it | Order in the loop; failpoint tests |
| I2 | A checkpoint never advances past a change that has not been durably applied | Checkpoint written in the destination transaction (transactional) or after destination ack (others) |
| I3 | A replayed batch has no additional effect | Upsert-by-key writes; transactional checkpoint filtering; HTTP idempotency keys |
| I4 | Invalid records are never dropped silently | Dead-letter table with reason; `on_invalid: fail` default |
| I5 | Conflicts are never resolved silently | Every decision recorded with its reason; default policy `manual` |
| I6 | Credentials never appear in logs, errors, state, or history | Secret type with redacted `Debug`/`Display`; env/file references only; redaction tests |
| I7 | Only one runner applies a given pipeline at a time | Lease with fencing token (state store) + destination-side token check |

### 4.2 Recovery

On start, for every stream: read the destination checkpoint (if the destination is transactional) and the
state-store checkpoint. If they differ, the destination wins and the state store is repaired (a crash happened
after the destination commit but before the state write). If the destination has *no* checkpoint but the state
store has one, the run stops with a named error (the destination was reset or replaced) unless `--resync` is
given — SyncForge never guesses.

Corrupted state (unparseable checkpoint JSON, unknown schema version) stops the pipeline with a named error and
the remedy; nothing is overwritten automatically.

## 5. Modes

| Mode | Reads | Sees deletes | Guarantee (PostgreSQL → PostgreSQL) |
|---|---|---|---|
| `full` | Keyset-paged snapshot | Yes (via `delete_missing: true` sweep) | Transactional apply per batch; final state equals source snapshot |
| `incremental` | `(cursor, key) > checkpoint − lookback` | Only with `soft_delete_column` | Effectively-once; rows committed later than `lookback` can be missed (documented, reconcile detects) |
| `cdc` | pgoutput via slot peek | Yes | Transactional apply in commit order; slot advanced after commit |

## 6. State store (`syncforge-state`)

One SQLite file (WAL, `synchronous=FULL`), schema-versioned with forward-only migrations. Tables: `pipelines`,
`runs`, `stream_progress`, `checkpoints`, `dead_letters`, `conflicts`, `reconciliations`, `leases`, `audit`.
`syncforge` refuses a state file whose schema version is newer than it understands.

## 7. Error model

`core::Error { kind, message, hint }` where `kind ∈ {Config, Connection, Auth, Timeout, Database, Schema,
InvalidRecord, Conflict, State, Internal}`. `Connection` and `Timeout` (and SQLSTATE class 08, 40001, 40P01,
57P0x) are *transient*: the executor retries them with capped exponential backoff and jitter; everything else
stops the stream with the error and its hint. Error messages never include row values or credentials.

## 8. Observability

- JSON-lines structured logs (`--log-format json`) or human text; every line carries `pipeline`, `stream`, `run`.
- Execution history (`syncforge history`), per-stream progress (`syncforge status`).
- Metrics counters per run: `records_read`, `records_written`, `records_skipped`, `dead_lettered`,
  `conflicts_detected`, `batches_committed`, `retries`, `apply_duration_ms`, `read_duration_ms`.
