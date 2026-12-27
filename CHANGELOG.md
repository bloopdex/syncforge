# Changelog

All notable changes are listed here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and versions follow [Semantic Versioning](https://semver.org/). The configuration format and the CLI (commands,
options, exit codes, `--json` output fields) are the public interface.

## [Unreleased]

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

### Fixed during development (each with a regression test)
- JSON `null` in json/jsonb columns was written as SQL `NULL`.
- Run-level failures were missing from the log.
- Text-key copies were quadratic (one sort per page); now one sort per run (6.5× faster at 1M rows).
- Malformed checkpoints lacked the `--resync` remedy; a bad cursor was reported as an invalid record.
- Enum key columns failed every read.
- Rejected values appeared in PostgreSQL data-error messages (logs, dead letters); now redacted.
- A boolean soft-delete flag set to `false` deleted the row.
- A destination role without `CREATE` on the database could not run even with the bookkeeping table in place.

[Unreleased]: https://github.com/bloopdex/syncforge/compare/v1.0.0...HEAD
[1.0.0]: https://github.com/bloopdex/syncforge/releases/tag/v1.0.0
