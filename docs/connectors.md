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

- **Writes:** set-based `INSERT … ON CONFLICT (key) DO UPDATE … WHERE` *(the row's text forms differ, compared
  `COLLATE "C"`)*, and `DELETE … USING`, with the checkpoint upsert, in one transaction per batch. Rows that did
  not change are not rewritten, so `UPDATE` triggers and replication only see real changes. Comparing text forms
  means a case-only change in a `citext` column, or a reordered `json` value, is still applied.
- **Run lock:** `pg_try_advisory_lock(1600082758, hashtext(pipeline))`, held for the session and re-taken after
  every reconnect. If it is held when re-taking it (the server may not have noticed our dropped session yet, or
  another process took it in between), the attempt is retried like a connection error; nothing is written
  without the lock.
- **Table checks:** see [configuration](configuration.md#destination-table-requirements).

## SQLite destination

- The database file and its tables must exist. SyncForge never creates them.
- On open, SyncForge sets `journal_mode = WAL` (persistent: it stays set in the file), `synchronous = FULL` and
  `foreign_keys = ON`. Each batch runs in `BEGIN IMMEDIATE`, with a 30 s busy timeout.
- Bookkeeping table: `_syncforge_checkpoints`, created on first use.
- Run lock: an OS lock on `<database>.syncforge-<pipeline>.lock` next to the database file, released when the
  process exits (including crashes).
- Columns whose affinity would change values are refused before anything is written, e.g. a decimal into a `REAL`
  or `NUMERIC` column, where SQLite would round it. The error names the column and the fix (declare it `TEXT`).
- Key columns must order and compare exactly like the source's: decimal keys are refused (SQLite would order them
  as text), and so are unique indexes with a non-`BINARY` collation on a key column. A primary key without a
  unique index is accepted only when it is a single `INTEGER` column (the rowid).
