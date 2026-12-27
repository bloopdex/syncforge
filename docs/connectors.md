# Connectors

| Kind | Source | Destination | Transactional apply | Run lock |
|---|---|---|---|---|
| `postgres` | yes (PostgreSQL 12+; tested versions in [testing](testing.md#tested-environments)) | yes | yes: data + checkpoint in one transaction | session advisory lock |
| `sqlite` | no | yes | yes: data + checkpoint in one transaction | OS file lock |

## Canonical types

Every value passes through one canonical model ([architecture](architecture.md#3-canonical-model)) and is never
converted lossily.

| PostgreSQL | Canonical | SQLite column must have affinity |
|---|---|---|
| `boolean` | Bool | INTEGER, NUMERIC or BLOB (stored as 0/1) |
| `smallint`, `integer`, `bigint` | Int | INTEGER, NUMERIC or BLOB |
| `real`, `double precision` (incl. `NaN`, `±Infinity` in PostgreSQL) | Float | REAL or BLOB (`NaN` is refused: SQLite would store NULL) |
| `numeric` | Decimal (exact digits) | TEXT or BLOB |
| `text`, `varchar`, `char`, `name`, enum types | Text | TEXT or BLOB |
| `bytea` | Bytes | BLOB |
| `date`, `time`, `timestamp`, `timestamptz` | ISO-8601 text (UTC for `timestamptz`) | TEXT or BLOB |
| `uuid` | Uuid | TEXT or BLOB |
| `jsonb` (JSON `null` stays distinct from SQL `NULL`; numbers keep every digit) | Json | TEXT or BLOB |
| `json` (exact text: key order, whitespace and duplicate keys are kept) | Other | TEXT or BLOB |
| anything else (arrays, ranges, geometric, domains over them…) | Other (PostgreSQL text form) | TEXT or BLOB |

Domains are mapped by their base type. PostgreSQL → PostgreSQL copies use the destination column's own type: a
value that does not fit (too long, out of range, wrong enum label) is an *invalid record* (see `on_invalid`).

**Destination column types (PostgreSQL).** A destination column must have the source column's canonical type
(an integer may also go into `numeric`), and must not silently change values. Before anything is written, these
are refused, naming the column and both types:

| Source | Refused destination |
|---|---|
| `numeric(p,s)` | `numeric(p2,s2)` with `s2 < s` or fewer integer digits (`p2 - s2 < p - s`) |
| unconstrained `numeric` | any constrained `numeric(p,s)` (an unconstrained one accepts everything) |
| `double precision` | `real` |
| `time`/`timestamp`/`timestamptz` (precision *n*, default 6) | the same type with less precision |
| anything but the same `char(n)` | `char(n)` (it pads with spaces) |
| `json` | `jsonb`, and the reverse (one keeps exact text, the other normalizes it) |
| any type | a type with another canonical type (e.g. `bigint` → `text`); "other" types must match exactly |

Narrowing that PostgreSQL itself rejects (too-long `varchar(n)`, integer overflow) is allowed: those rows fail
loudly as invalid records.

**Key order.** Keys are compared bytewise: text keys `COLLATE "C"` in PostgreSQL, `BINARY` in SQLite. Every
connector therefore agrees on order whatever the database collation. JSON and "other" types cannot be keys.

## PostgreSQL source

- **Privileges:** `CONNECT` on the database, `USAGE` on the schema, `SELECT` on each table. Sessions are read-only
  (`default_transaction_read_only = on`). Nothing is ever written to the source.
- **Key:** the primary key, or `key:` columns covered by a valid, non-partial unique index and declared `NOT NULL`.
- **Reads:** one server-side cursor per stream per run, inside a `REPEATABLE READ READ ONLY` transaction. The
  server sorts once per run and a full copy reads one consistent snapshot. While a stream is being copied, that
  transaction holds back vacuum on the source: on very large, very busy tables, schedule full copies accordingly.
- **Incremental cursor:** an integer, `date`, `timestamp` or `timestamptz` column, read as `(cursor, key) >
  checkpoint`. An index on `(cursor, key)` makes each run proportional to the change volume instead of the table.
- **Large text-keyed tables:** an index `ON t (key COLLATE "C")` lets the server stream rows without sorting
  ([benchmarks](benchmarks.md#p1--text-key-paging-was-quadratic-fixed)).

## Change data capture (mode `cdc`)

The PostgreSQL source reads its write-ahead log through a logical replication slot with the built-in `pgoutput`
plugin. No extension, no trigger and no replication connection: SyncForge calls
`pg_logical_slot_peek_binary_changes` over an ordinary session ([ADR-008](adr/008-cdc-with-peek-and-advance.md)).

**Setup on the source:**

```sql
-- postgresql.conf: wal_level = logical (restart), max_replication_slots >= 1 per cdc pipeline
ALTER ROLE sync_reader REPLICATION;                 -- slot functions need the REPLICATION attribute
CREATE PUBLICATION syncforge FOR TABLE public.orders, public.lines;
```

```yaml
    mode: cdc
    cdc: { publication: syncforge }      # slot: syncforge_<pipeline> unless set
```

**How a run works:**
1. The first run (or `--resync`) creates the slot, then copies every stream from a snapshot taken after the slot
   existed (`full` mode, resumable page by page).
2. Every run then applies the changes logged since the slot was created, in batches of whole source transactions,
   in commit order. Each batch commits in one destination transaction with the log position (scope `@cdc`).
3. Only at the next read, after the destination commit, does SyncForge advance the slot. A crash in between makes
   the next run see those transactions again. Their commit position is at or before the checkpoint, so they are
   skipped.

The snapshot can already contain some changes that the log then replays. Every logged change carries the whole
new row (upsert) or the key (delete), so replaying in commit order converges to the source.

**Requirements and refusals** (all checked before anything is written, each with its remedy):
- The publication must exist, publish inserts, updates and deletes, include every stream's table, and must not
  filter rows (`WHERE`). With a column list, it must publish every synchronized column.
- The table's replica identity must carry the stream key: the default identity with the key being the primary
  key, an identity index on exactly the key columns, or `REPLICA IDENTITY FULL`.
- `TRUNCATE` of a synchronized table stops the pipeline: it cannot be applied as row changes. Run `--resync`, or
  publish without truncates (`publish = 'insert, update, delete'`) and accept that truncates are not replicated.
- A dropped or renamed synchronized column, or a column whose type changed, stops the pipeline with the column
  named (see [schema changes](guarantees.md)). Columns added to the source table are ignored until the
  configuration includes them.
- A slot that is missing, or ahead of the pipeline's checkpoint (another consumer used it), stops the pipeline:
  changes may have been lost to it. `--resync` takes a new snapshot.

**Large values.** PostgreSQL does not log a TOASTed value that an update left unchanged. SyncForge reads the
current value of such columns from the source before applying the batch. A later change to that row is applied
after it anyway; a row that no longer exists was deleted later, and that delete follows in the log.

**Bidirectional** (`cdc.bidirectional: true`, PostgreSQL 16+): the slot is read with pgoutput's `origin 'none'`, so
changes written under a replication origin (what the other direction applied) are left out
([ADR-011](adr/011-bidirectional-sync-with-origins-and-commit-times.md)). Every change carries its source
commit time, which the destination compares under `on_conflict: latest`.

**Retention.** The slot makes the source keep WAL from the oldest unapplied change. When the log has nothing more, the position
moves to the server's flushed WAL, so transactions that produced no rows (unpublished tables, filtered origins)
are not retained. A pipeline that stops running
makes WAL grow without bound. Run it on a schedule (`run --every`), cap retention with `max_slot_wal_keep_size`,
and remove the slot of a retired pipeline with `syncforge drop-slot -p <pipeline>`.

**Memory.** A batch holds whole transactions: a single source transaction of N row changes is read and applied
as one batch of N changes.

## PostgreSQL destination

- **Privileges:** `SELECT, INSERT, UPDATE, DELETE` on each destination table. The first run creates the bookkeeping
  schema and table below, which needs `CREATE` on the database. If the runtime role must not have that, create them
  once as an administrator and grant them:

  ```sql
  CREATE SCHEMA syncforge;
  CREATE TABLE syncforge.checkpoints (
      pipeline text NOT NULL,
      scope text NOT NULL,
      position jsonb NOT NULL,
      updated_at timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (pipeline, scope)
  );
  GRANT USAGE ON SCHEMA syncforge TO sync_writer;
  GRANT SELECT, INSERT, UPDATE, DELETE ON syncforge.checkpoints TO sync_writer;
  ```

  Streams with `on_conflict: fail` or `dead_letter` also need `syncforge.row_hashes`, created by the first such run
  (`CREATE` on schema `syncforge`), or beforehand:

  ```sql
  CREATE TABLE syncforge.row_hashes (
      pipeline text NOT NULL, scope text NOT NULL, key_hash text NOT NULL, row_hash text NOT NULL,
      PRIMARY KEY (pipeline, scope, key_hash)
  );
  GRANT SELECT, INSERT, UPDATE, DELETE ON syncforge.row_hashes TO sync_writer;
  ```

- **Writes:** set-based `INSERT … ON CONFLICT (key) DO UPDATE … WHERE` *(the row's text forms differ, compared
  `COLLATE "C"`)*, and `DELETE … USING`, with the checkpoint upsert, in one transaction per batch. Rows that did
  not change are not rewritten, so `UPDATE` triggers and replication only see real changes. Comparing text forms
  means a case-only change in a `citext` column, or a reordered `json` value, is still applied.
- **Conflict detection** (`on_conflict: fail`/`dead_letter`): before each set-based statement, the current rows of
  its keys are read `FOR UPDATE` and checked with their stored hashes in the same transaction
  ([ADR-009](adr/009-conflict-detection-with-last-written-row-hashes.md)).
- **`on_conflict: latest`** (PostgreSQL 14+, `track_commit_timestamp = on`): the destination creates the
  replication origin `syncforge:<database>:<pipeline>` and writes under it from every session, which needs
  `GRANT EXECUTE ON FUNCTION pg_replication_origin_oid(text), pg_replication_origin_create(text),
  pg_replication_origin_session_setup(text)` for non-superusers. Before each statement it reads the current rows
  `FOR UPDATE` with `pg_xact_commit_timestamp_origin(xmin)` (who wrote them last, and when) and leaves out the
  changes that lose ([configuration](configuration.md#bidirectional-sync)). No bookkeeping table.
- **Run lock:** `pg_try_advisory_lock(1600082758, hashtext(pipeline))`, held for the session and re-taken after
  every reconnect. If it is held when re-taking it (the server may not have noticed our dropped session yet, or
  another process took it in between), the attempt is retried like a connection error; nothing is written
  without the lock.
- **Stream locks:** `pg_try_advisory_lock(1600082758, hashtext('<pipeline>:<stream scope>'))`, taken by the
  session that writes the stream (a worker with `parallelism` above 1, or the single session), held and re-taken
  like the run lock. A stream whose lock is held elsewhere fails with "another SyncForge run is writing stream …"
  ([ADR-010](adr/010-concurrent-streams-with-per-stream-locks.md)).
- **Table checks:** see [configuration](configuration.md#destination-table-requirements).

## SQLite destination

- The database file and its tables must exist. SyncForge never creates them.
- On open, SyncForge sets `journal_mode = WAL` (persistent: it stays set in the file), `synchronous = FULL` and
  `foreign_keys = ON`. Each batch runs in `BEGIN IMMEDIATE`, with a 30 s busy timeout.
- Bookkeeping tables: `_syncforge_checkpoints`, created on first use, and `_syncforge_row_hashes` for streams
  with conflict detection.
- Run lock: an OS lock on `<database>.syncforge-<pipeline>.lock` next to the database file, released when the
  process exits (including crashes).
- Columns whose affinity would change values are refused before anything is written, e.g. a decimal into a `REAL`
  or `NUMERIC` column, where SQLite would round it. The error names the column and the fix (declare it `TEXT`).
- Key columns must order and compare exactly like the source's: decimal keys are refused (SQLite would order them
  as text), and so are unique indexes with a non-`BINARY` collation on a key column. A primary key without a
  unique index is accepted only when it is a single `INTEGER` column (the rowid).
