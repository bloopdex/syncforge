# Configuration reference

SyncForge reads one YAML file (default `syncforge.yaml`, or `--config <path>`). Parsing is strict:

- unknown fields are errors;
- duplicate keys are errors;
- files over 4 MiB are refused;
- every problem is reported together, with its path (`pipelines[0].streams[1].cursor: …`).

Check a file without connecting to anything:

```sh
syncforge validate --config syncforge.yaml
```

Complete, validated examples are in [`examples/`](../examples).

## File

| Field | Required | Default | Meaning |
|---|---|---|---|
| `version` | yes | — | Configuration format version. This release reads `1` |
| `state` | no | `.syncforge/state.db` | State store path (history, checkpoints, dead letters). Relative paths are resolved against the configuration file's directory |
| `pipelines` | yes | — | One or more pipelines; names must be unique |

## Pipeline

| Field | Required | Default | Meaning |
|---|---|---|---|
| `name` | yes | — | Unique name: letters, digits, `-`, `_`. Used for locks, checkpoints and history |
| `source` | yes | — | Endpoint to read from (see below). Kinds: `postgres` |
| `destination` | yes | — | Endpoint to write to. Kinds: `postgres`, `sqlite` |
| `mode` | yes | — | `full`, `incremental` or `cdc` (see [guarantees](guarantees.md)) |
| `cdc.publication` | cdc only | — | A publication on the source that includes every stream's table (see [connectors](connectors.md#change-data-capture-mode-cdc)) |
| `cdc.slot` | no | `syncforge_<name>` | The replication slot SyncForge creates and owns. Lowercase letters, digits, `_`; one per pipeline |
| `batch_size` | no | `1000` | Rows per batch (1–100000). Each batch is one destination transaction |
| `on_invalid` | no | `fail` | `fail`: stop the stream at the first record the destination rejects. `dead_letter`: record its key and reason, skip it, continue |
| `retry.max_attempts` | no | `5` | Attempts per operation for transient errors (1–100) |
| `retry.initial_backoff_ms` | no | `200` | First backoff; doubles per attempt, with jitter |
| `retry.max_backoff_ms` | no | `10000` | Backoff cap |
| `mask_key_env` / `mask_key_file` | with `mask: hash` | — | The secret key for hash masks, from an environment variable or a file (one of the two). Changing it changes every hash |
| `streams` | yes | — | One or more tables |

## Endpoint

| Field | Kinds | Default | Meaning |
|---|---|---|---|
| `kind` | all | — | `postgres` or `sqlite` |
| `url` | postgres | — | `postgres://user@host:port/database`. **Must not contain a password**; the file is refused if it does |
| `password_env` | postgres | — | Name of an environment variable holding the password |
| `password_file` | postgres | — | File holding the password (a trailing newline is ignored), e.g. a Docker or Kubernetes secret |
| `tls` | postgres | `verify-full` | `verify-full`: encrypt and verify the certificate and host name. `require`: encrypt without verification. `disable`: plaintext (local tests only) |
| `ca_file` | postgres | system roots | PEM CA bundle for `verify-full` |
| `connect_timeout_secs` | postgres | `10` | Connection timeout |
| `statement_timeout_secs` | postgres | `300` | Per-statement timeout. A timeout is retried like a transient error |
| `path` | sqlite | — | SQLite database file. It must already exist; SyncForge never creates it |

At most one of `password_env` and `password_file` may be set. Passwords are read when a run starts, never stored,
and never printed.

## Stream

| Field | Required | Default | Meaning |
|---|---|---|---|
| `source` | yes | — | Source table, `schema.table` or `table` |
| `destination` | no | same as `source` | Destination table. For SQLite use the bare table name |
| `key` | no | source primary key | Key columns. A custom key needs a unique index on the source and must not be nullable |
| `columns` | no | every source column | Columns to synchronize; must include the key |
| `cursor` | incremental only | — | Column that increases on every insert and update: an integer, `date`, `timestamp` or `timestamptz` |
| `lookback_secs` | incremental only | `300` for temporal cursors, `0` for integer cursors | Window re-read at the start of each run to catch late-committing transactions. Must be `0` for integer cursors |
| `soft_delete_column` | incremental only | — | Boolean or nullable column. A row whose value is `true` or not `NULL` is deleted from the destination |
| `delete_missing` | full, cdc | `false` | After copying (in cdc mode: after the snapshot), delete destination rows whose key no longer exists in the source |
| `transform` | no | none | Filter, mask and rename (below) |

### Transforms

```yaml
    mask_key_file: /run/secrets/syncforge_mask_key   # pipeline level, needed by `hash`
    streams:
      - source: public.users
        transform:
          filter:                                       # every condition must hold
            - { column: region, in: [eu, uk] }
            - { column: deleted_at, is_null: true }
          mask: { email: hash, phone: redact }
          rename: { email: email_hash }                 # source column: destination column
```

Each source row is filtered, then masked, then renamed. All three name **source** columns, which must be
synchronized (in `columns:`, if you list them).

| Part | Behavior |
|---|---|
| `filter` | Conditions: `equals: v`, `in: [v, …]`, `not_in: [v, …]` or `is_null: true\|false`, one per condition. Values are compared with the column value's text form: `true`/`false` for booleans, otherwise as PostgreSQL prints it (`3`, `12.50`, `2026-01-31`, `eu`). `NULL` never matches `equals`, `in` or `not_in`. A row that does not match is **deleted** from the destination when it is next read, so a row that stops matching leaves it |
| `mask: hash` | Keyed BLAKE3 of the value, as 64 hex characters (destination column: text). Equal values give equal hashes, so masked columns still join; without the key the value cannot be recovered or brute-forced from a dictionary. `NULL` stays `NULL` |
| `mask: redact` | `NULL` (the destination column must be nullable) |
| `rename` | The destination column name. The destination table must have the new names |

Key columns cannot be masked: the destination would lose the row identity and order. `reconcile` applies the same
transform to the source before comparing. In `incremental` and `cdc` modes, rows already written keep the
transform of their time, so a run whose transform changed stops until `--resync`. `full` rewrites every row
anyway and needs no resync. In `full` mode, each run sends a delete for every source row the filter rejects
(a no-op when the row is absent), so a filter that rejects most of a large table costs time.
## Destination table requirements

SyncForge never creates or alters your tables. Before the first batch it checks each destination table and
refuses, with the reason, when:

- a synchronized column is missing, or is a generated column;
- there is no unique index on exactly the key columns;
- a column that is *not* synchronized is `NOT NULL` without a default (inserts would fail);
- (SQLite) a column's affinity would change values, e.g. a decimal into a `REAL` column.

See [connectors](connectors.md) for type mappings and privileges.
