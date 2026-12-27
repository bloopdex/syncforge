# Changelog

All notable changes are listed here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and versions follow [Semantic Versioning](https://semver.org/). The configuration format and the CLI (commands,
options, exit codes, `--json` output fields) are the public interface.

## [Unreleased]

## [4.0.0] — 2026-12-27

Bidirectional sync between two PostgreSQL databases (ADR-011), a management API (ADR-012), a library API that is
stable from here on (ADR-013) and more release platforms. Measured against 3.0.0 in docs/benchmarks.md.

### Added
- Bidirectional sync between two PostgreSQL databases (ADR-011): two cdc pipelines with `cdc: { bidirectional: true }`.
  Changes one direction applied are never sent back (replication origins; PostgreSQL 16+). Concurrent writes
  converge to the later commit, deletes always win, and pairing fills in rows only one side has. Known limit: a
  key one side both deletes and writes while the other side changes it can diverge; `reconcile` reports it.
- `on_conflict: latest` (mode cdc, PostgreSQL 14+ destination with `track_commit_timestamp = on`): the most recent
  write wins by commit time. Losing changes are counted as `superseded` in run reports.
- `syncforge serve`: a management API (ADR-012, docs/api.md). It shows run history and dead letters, starts runs,
  exposes Prometheus metrics (`/metrics`) and can run every pipeline on a schedule (`--every`). It needs a bearer
  token, and it listens on loopback unless `--allow-remote-plaintext` is given.
- Packaging: release binaries for Linux arm64 (static) and macOS on Apple silicon, alongside Linux x86_64 and
  Windows; a multi-arch container image `ghcr.io/bloopdex/syncforge` (distroless, non-root); docs/install.md.

### Changed
- CDC: when the change log has nothing more, the checkpoint moves to the server's flushed WAL, so the slot no
  longer retains WAL of transactions that produced no rows (writes to unpublished tables).
- **Library API is stable from 4.0** (ADR-013): types that will grow are `#[non_exhaustive]` and built with
  constructors (`Change::upsert`/`delete`/`with_origin`, `Origin::new`, `ReadBatch::new`, `StreamBinding::new`, `Endpoint::new`,
  `StreamConfig::new`, `PipelineConfig::new`, `CdcConfig::new`) or `Default` plus field assignment (`Capabilities`,
  `ApplyStats`, `RunOptions`). Matches on `Mode`, `ErrorKind`, `Health`, `OnConflict` and similar need a `_` arm.
  New fields: `Change.origin`, `Capabilities.latest_wins`, `ApplyStats`/`RunStats.superseded`,
  `CdcConfig.bidirectional`; new variant `OnConflict::Latest`.
- The configuration format stays `version: 1`: every 4.0 addition is optional and defaults to 3.x behavior, so
  no migration is needed (ADR-013).

### Upgrading from 3.x
- Configuration files and state stores keep working unchanged; nothing new is on unless configured.
- Library users: struct literals and exhaustive matches of the types listed above no longer compile; use the
  constructors and add `_` arms. Connectors written that way keep compiling through 4.x.
- CDC checkpoints may now be ahead of the last change read (the server's flushed WAL position). A 3.x runner
  can resume from them, but run one version per pipeline.

## [3.0.0] — 2026-12-27

Concurrent streams (ADR-010). Everything else measured for v3 and not built is listed with its numbers in
docs/benchmarks.md ("Parallel headroom", "Partitioned copy of one table").

### Added
- `parallelism: N` (pipeline, default 1): `full` and `incremental` streams are synchronized concurrently by up to N
  workers, each with its own source and destination connections, for PostgreSQL destinations. Every stream is also
  fenced by its own lock, so a second runner can never write a stream a worker is writing (ADR-010; see "Upgrading from 2.x"). Measured
  about 4× faster for four tables with `parallelism: 4` (docs/benchmarks.md).
- `syncforge-bench headroom` and `partition`, and an on-demand `bench` workflow (hosted Linux and Windows runners).

### Changed
- Connector contract: `Capabilities` gained `parallel_apply`; destinations with it are also locked per stream
  (`lock("<pipeline>:<stream scope>")`, released with the new `unlock`, default no-op). `StateStore` requires `Send`.
  Library: `Engine::with_workers`.
- PostgreSQL: every run also takes one advisory lock per stream, held while the stream runs, and refuses two
  streams that resolve to the same destination table (`orders` and `public.orders`).

### Upgrading from 2.x
- Do not run a 2.x and a 3.x runner on the same pipeline: 2.x takes no stream locks, so only the pipeline lock
  separates them. Upgrade every host that runs the pipeline.
- No configuration or state changes are needed; `parallelism` defaults to 1.

## [2.0.0] — 2026-12-27

Upgrading from 1.x: configuration files keep working unchanged, and the state store is migrated on open (after
which 1.x refuses it, naming the version). Library users and connector authors: see "Changed" for the connector
contract and `Engine` changes.

### Added
- `mode: cdc` for PostgreSQL sources: a snapshot of every stream, then committed changes (inserts, updates,
  deletes, key changes) read from a logical replication slot with pgoutput. Whole source transactions are applied
  atomically in commit order, across streams. The slot is advanced only to a position the destination has
  committed. New `cdc:` pipeline block (`publication`, optional `slot`). A stream added to a cdc pipeline later is refused until `--resync`. See docs/connectors.md and ADR-008.
- `syncforge drop-slot` removes a CDC pipeline's replication slot.
- Schema-change detection: an `incremental` or `cdc` run that finds a new or retyped source column stops before
  reading, until `--resync` (or the old columns are listed under `columns:`).
- Per-stream `transform:` with `filter` (rows that stop matching are deleted), `mask` (`hash`: keyed BLAKE3;
  `redact`: NULL) and `rename`, applied in every mode and by `reconcile`. Pipeline-level `mask_key_env` /
  `mask_key_file`. A changed transform or mask key stops `incremental`/`cdc` runs until `--resync`, as does a transform added to a
  pipeline whose rows were synchronized before SyncForge recorded one (an upgrade from 1.x).
- Conflict detection: per-stream `on_conflict: overwrite` (default) | `fail` | `dead_letter`. With detection,
  the destination keeps the hash of each row SyncForge writes, in the batch's transaction, and checks later
  changes against the current row under a lock. A row edited or deleted by someone else is never overwritten
  silently (ADR-009). New bookkeeping table `syncforge.row_hashes` / `_syncforge_row_hashes`.
- `syncforge doctor`: checks a pipeline without synchronizing (tables, privileges, cursor indexes, CDC settings,
  slot lag and status, checkpoints) and exits 1 on any failing check. `Source::diagnose` (default: no findings).
- Destination contract suite (`syncforge_core::contract::destination_suite`) for connector authors, run against both
  built-in destinations; library and connector guide (docs/sdk.md) with a compiled embedding example.
- Benchmarks for CDC and conflict detection (`conflicts`, `cdc` scenarios).

### Changed
- Connector contract: `Destination::apply` takes all of the pipeline's stream bindings, and `Change::stream`
  selects one, so a batch can span streams. `Source` gained `cdc_start`, `cdc_read` and `cdc_drop` (default:
  unsupported).
- State store schema version 2 (adds `stream_columns`); older state files are migrated on open.
- Connector contract: `Capabilities` gained `conflict_detection`; `clear_checkpoint` also forgets a stream's tracked
  rows.
- Library: `Engine::new` replaces building `Engine` as a struct literal; `reconcile::compare` takes the stream's
  transform.
- In `mode: cdc`, `cursor`, `lookback_secs` and `soft_delete_column` are rejected (the log carries every change).

## [1.0.0] — 2026-12-27

First stable release.

### Added
- Sync engine with a per-batch checkpoint protocol: data and checkpoint commit in one destination transaction;
  the destination checkpoint is authoritative and the local state store is repaired from it.
- PostgreSQL source: discovery of keys, types and indexes; full and incremental (cursor + key) reads through
  server-side cursors; lookback window for late commits; soft deletes (boolean flag or nullable column).
- PostgreSQL destination: set-based upserts that skip identical rows, deletes, advisory-lock run exclusion that
  survives reconnects, table compatibility checks, least-privilege operation.
- SQLite destination: lossless affinity checks, `BEGIN IMMEDIATE` batches, file-lock run exclusion.
- Full mode with copy → delete sweep (`delete_missing`) → complete phases, resumable at every step.
- Invalid-record handling: `on_invalid: fail` (default) or `dead_letter` with isolation by bisection.
- Retries with capped exponential backoff and jitter for connection errors and timeouts; detection of
  commits whose outcome was unknown.
- `syncforge` CLI: `validate`, `run` (with `--resync` and `--every`), `status`, `history`, `reconcile`,
  `dead-letters`; JSON output and JSON-lines logs; exit codes 0–4.
- Reconciliation: ordered row-by-row comparison of every synchronized column, with differing keys.
- Strict YAML configuration (unknown fields and duplicate keys rejected, all problems reported at once);
  passwords from env or file only; TLS `verify-full` by default.
- Test suite with real PostgreSQL clusters and crash/fault injection covering 18 failure scenarios;
  benchmark harness.

### Fixed during development (regression tests listed in docs/project/PROGRESS.md)
- JSON `null` in json/jsonb columns was written as SQL `NULL`.
- Run-level failures were missing from the log.
- Text-key copies were quadratic (one sort per page); now one sort per run (6.5× faster at 1M rows).
- Malformed checkpoints lacked the `--resync` remedy; a bad cursor was reported as an invalid record.
- Enum key columns failed every read.
- Rejected values appeared in PostgreSQL data-error messages (logs, dead letters); now redacted.
- A boolean soft-delete flag set to `false` deleted the row.
- A destination role without `CREATE` on the database could not run even with the bookkeeping table in place.
- The full-mode delete sweep trusted the destination's key order: a destination ordering keys differently
  (SQLite decimal keys, `NOCASE` indexes) could have rows deleted. The sweep now verifies order and refuses.
- Checkpoint key and cursor values were written to logs.
- `json` columns lost key order and whitespace; `jsonb` numbers lost digits beyond 64-bit floats.
- `json` destination columns failed every batch; case-only changes in `citext`/`NOCASE` columns were skipped.
- Narrower PostgreSQL destination columns (scale, precision, `real`, `char(n)`) silently rounded or padded
  values; they are now refused before anything is written.
- `reconcile` reported soft-deleted source rows as missing.
- Failing to re-take the run lock after a reconnect was final; it is now retried.

[Unreleased]: https://github.com/bloopdex/syncforge/compare/v4.0.0...HEAD
[4.0.0]: https://github.com/bloopdex/syncforge/compare/v3.0.0...v4.0.0
[3.0.0]: https://github.com/bloopdex/syncforge/compare/v2.0.0...v3.0.0
[2.0.0]: https://github.com/bloopdex/syncforge/compare/v1.0.0...v2.0.0
[1.0.0]: https://github.com/bloopdex/syncforge/releases/tag/v1.0.0
