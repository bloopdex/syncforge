# SyncForge

**Keep two databases equal, and prove it.**

SyncForge is a self-hosted data synchronization engine for developers. It copies tables from PostgreSQL into
PostgreSQL or SQLite, survives crashes and network failures without losing or duplicating data, and comes with a
`reconcile` command that compares every row on both sides and names the keys that differ.

It is a single binary with a YAML file. It needs no broker, no JVM, no cluster and no extensions in your database.

A real session, in which someone edits the copy by hand between runs:

```console
$ syncforge run
run #1 shop succeeded in 2359 ms: read 110311, upserted 110311, deleted 0, dead-lettered 0, retries 0

$ syncforge reconcile
public.customers: DIFFERENT — source 12000 rows, destination 11999 rows, matching 11999, missing 1, extra 0, different 0
  missing_in_destination   key [7]
public.orders: DIFFERENT — source 98311 rows, destination 98312 rows, matching 98310, missing 0, extra 1, different 1
  different                key [42]
  extra_in_destination     key [900001]

$ syncforge run
run #2 shop succeeded in 1602 ms: read 110311, upserted 2, deleted 1, dead-lettered 0, retries 0

$ syncforge reconcile
public.customers: CONSISTENT — source 12000 rows, destination 12000 rows, matching 12000, missing 0, extra 0, different 0
public.orders: CONSISTENT — source 98311 rows, destination 98311 rows, matching 98311, missing 0, extra 0, different 0
```

## Why

Tools like Debezium, Airbyte, Meltano and SymmetricDS are strong, but they are platforms: brokers, workers,
schedulers, a web UI, or triggers installed in your database. When all you need is *these tables, over there,
equal, reliably*, that is a lot to run and a lot to trust. SyncForge focuses on that one job and makes its
guarantees explicit and tested. The comparison and the reasoning are in the
[research notes](docs/research/phase-0-research.md).

## What it guarantees

- **No loss or duplication on crash.** Each batch's data and its checkpoint commit in one destination
  transaction, so a kill at any point resumes exactly after the last committed batch. Tested by crashing at every
  step of the protocol.
- **Safe to re-run.** Replays change nothing, and unchanged rows are not rewritten.
- **Exact values.** Decimals keep their digits, floats round-trip, JSON `null` stays distinct from SQL `NULL`,
  and SQLite columns that would alter values are refused.
- **Nothing silent.** Invalid records stop the run (or go to a dead-letter list with key and reason). A
  destination that was reset is not silently re-filled. Corrupt state is refused, not guessed.
- **No credentials in output.** Passwords come from env or files only, never appear in logs, errors or state,
  and TLS defaults to `verify-full`.
- **Verifiable.** `syncforge reconcile` compares every synchronized column of every row.

What it does **not** guarantee, such as hard deletes in incremental mode, late commits outside the lookback window,
or cross-table atomicity, is listed just as plainly in [docs/guarantees.md](docs/guarantees.md).

## Quick start

1. Install it: a binary from [Releases](https://github.com/bloopdex/syncforge/releases) (Linux x86_64 and arm64
   static, macOS Apple silicon, Windows x86_64) checked against `SHA256SUMS`, the container image
   `ghcr.io/bloopdex/syncforge`, or `cargo install` (Rust 1.89+). See [installing](docs/install.md).
2. Create the destination tables yourself: SyncForge never runs DDL on your tables. Each table needs a primary key
   or a unique index on the key.
3. Write `syncforge.yaml`:

   ```yaml
   version: 1
   pipelines:
     - name: shop
       source:      { kind: postgres, url: "postgres://reader@db1/shop",  password_env: SRC_PW }
       destination: { kind: postgres, url: "postgres://writer@db2/shop",  password_env: DST_PW }
       mode: full
       streams:
         - source: public.customers
         - source: public.orders
           delete_missing: true
   ```

4. Run it:

   ```sh
   syncforge validate              # checks the file, connects to nothing
   syncforge run                   # synchronize once
   syncforge run --every 5m        # or keep synchronizing
   syncforge reconcile             # prove both sides are equal (exit 3 if not)
   syncforge history               # what ran, when, and what happened
   ```

More examples, including incremental sync, CDC with masking and conflict detection, and SQLite destinations, are in [`examples/`](examples).

## Modes

| Mode | Reads | Deletes | Use when |
|---|---|---|---|
| `full` | Every row, in key order, through one server-side cursor | With `delete_missing: true` | Tables up to millions of rows; exact mirrors |
| `incremental` | Rows whose cursor column (`updated_at`, a sequence…) moved since the last run | Through a soft-delete column | Large tables with a reliable change timestamp |
| `cdc` | Committed changes from the PostgreSQL WAL through a logical replication slot (pgoutput), after a first snapshot | Yes, every delete | Exact replicas that need deletes and source transactions applied whole, in commit order ([setup](docs/connectors.md#change-data-capture-mode-cdc)) |

Pipelines with several tables can synchronize them concurrently with `parallelism: N` (`full` and `incremental`,
PostgreSQL destinations): about 4× faster for four tables in our measurements, each table still fenced so no two
runners ever write it at once.

Two writable PostgreSQL databases can also be kept in step both ways: two `cdc` pipelines with
`bidirectional: true`. A change is never echoed back, concurrent writes resolve to the later commit on both sides,
and deletes always win ([bidirectional sync](docs/configuration.md#bidirectional-sync)).

## Documentation

| | |
|---|---|
| [Installing](docs/install.md) | Release binaries, the container image, building from source |
| [Configuration](docs/configuration.md) | Every field, default and validation rule |
| [CLI](docs/cli.md) | Commands, options and exit codes |
| [Management API](docs/api.md) | `syncforge serve`: run triggers, history and Prometheus metrics behind a token |
| [Guarantees](docs/guarantees.md) | Promises, limits and recovery behavior |
| [Connectors](docs/connectors.md) | Type mappings, privileges and per-database behavior |
| [Security](docs/security.md) | Threat model and controls |
| [Testing](docs/testing.md) | The test suite and the 25 failure scenarios |
| [Benchmarks](docs/benchmarks.md) | Measured throughput and how to reproduce it |
| [Architecture](docs/architecture.md) | How it works inside |
| [Library and connectors](docs/sdk.md) | Embedding the engine, writing a connector, the contract suite |
| [Decisions](docs/adr) | Architecture decision records |

## Performance

On a Windows 11 workstation, with both databases in one local PostgreSQL 18 cluster, SyncForge copies about
35,000–68,000 rows per second and reconciles about 100,000 rows per second. These numbers depend heavily on the
machine. The [benchmarks](docs/benchmarks.md) explain how to measure your own.

## Status

4.0.0 completes the planned roadmap: full, incremental and CDC modes, transforms, conflict policies, concurrent
streams, bidirectional PostgreSQL sync, a management API and a library API that is stable through 4.x. SyncForge
is now in maintenance: fixes and security releases for 4.x, no new features without evidence of need (the
[maintenance policy](docs/project/MAINTENANCE.md)). Changes are in [CHANGELOG.md](CHANGELOG.md), the engineering record in the
[project tracker](docs/project/PROGRESS.md) and the [completion handoff](docs/project/HANDOFF.md).

## Contributing and license

See [CONTRIBUTING.md](CONTRIBUTING.md). Report security issues privately ([SECURITY.md](SECURITY.md)).
Licensed under the [MIT license](LICENSE).
