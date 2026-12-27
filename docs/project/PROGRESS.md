# SyncForge — Roadmap & Progress Tracker (resume point)

Read this first when resuming. Update it at every milestone. Never record a result that was not observed.

## Environment facts
- Repo: `A:\BloopLab\SyncForge` (git, branch `main`). GitHub account `bloopdex` (gh authenticated, ssh).
- PostgreSQL 18.7 portable binaries: `A:\BloopLab\tools\postgresql-18.7.0-x86_64-pc-windows-msvc\bin`
  (tests use `SYNCFORGE_PG_BIN`; CI sets `SYNCFORGE_REQUIRE_PG=1`).
- Rust 1.99.1 stable. No Docker, Go, Java or Python locally.
- Logseq graph: `S:\Logseq\pages`. Source of Truth: `A:\BloopLab\BloopLab-SOURCE-OF-TRUTH.md` (v1.0.44 at start;
  the copy in `S:\Logseq` is an older 1.0.37 snapshot — not edited).
- `BloopLab-Project-Lifecycle.md` does not exist anywhere in the workspace; SOT §15 is the lifecycle contract.

## Version roadmap
| Version | Scope | Status |
|---|---|---|
| v1.0.0 | Core engine, canonical model, connector contract, PostgreSQL source+destination, SQLite destination, full + incremental modes, transactional checkpoints, retry/recovery, YAML config, CLI, history, reconciliation, logging, failpoint tests | **released 2026-12-27** (`v1.0.0` on `8823f85`; docs/release/1.0.0.md) |
| v2.0.0 | PostgreSQL CDC (pgoutput), transformation pipelines, conflict detection + policies, schema evolution policy, HTTP destination, connector contract test suite, doctor | in progress: CDC, schema-change detection, transforms, conflict detection, doctor done |
| v3.0.0 | Parallel streams + partitioned snapshots, bounded-channel backpressure, leases + fencing, metrics endpoint, server-side reconciliation digests, benchmarks | planned |
| v4.0.0 | Bidirectional PG↔PG (origins + commit timestamps), conflict extensibility, management REST API, stable library API, config v2 + migration, packaging | planned |

## Log
- 2026-12-27: Phase 0 research + probes done (docs/research/phase-0-research.md). Architecture drafted.
- 2026-12-27: Engine, state store, PG source/destination, SQLite destination, CLI, 16-test E2E failure suite (commits 45ee257, e42683f).
- 2026-12-27: Benchmark harness (`syncforge-bench`) and baseline. Finding P1 (quadratic text-key paging) fixed with server-side cursors: 1M text-key copy 95.1 s → 14.7 s, reconcile ~6% slower (docs/benchmarks.md).
- 2026-12-27: Docs, CI (Linux+Windows with real PostgreSQL, MSRV, musl, cargo deny), release workflow; repo public. Independent pre-release review → D8–D14 fixed (`7a308dd`); their cost measured (docs/benchmarks.md).
- 2026-12-27: **v1.0.0 released** — tag on `8823f85`, release run 52096624826, assets checksum-verified (docs/release/1.0.0.md). Next: v2.0.0.
- 2026-12-27: v2 slice 1 — `mode: cdc` (pgoutput peeked from a slot, advanced only after the destination commit; ADR-008), multi-stream transactional apply (contract change), schema-change detection for incremental/cdc (state schema v2), `drop-slot`. New scenarios F19–F21. Mutation checks: disabling the TOAST fill or consuming the slot at read both fail tests.
- 2026-12-27: CDC slice CI green (run 52101346805). v2 slice 2 — transforms (filter → delete, keyed-hash/redact masks, rename) applied at the engine's commit and in reconcile; changed transform refused in incremental/cdc; `Engine::new`. Mutation check: disabling the filter fails the e2e test.
- 2026-12-27: Transforms CI green (run 52103082189). v2 slice 3 — conflict detection (ADR-009): row hashes kept in the destination transaction, `FOR UPDATE` check, `on_conflict: fail|dead_letter`, resync re-adopts. F22. P2 fixed (unchanged hashes were rewritten: rerun 4.57 s → ~3.5 s at 100k); CDC + conflict benchmarks recorded. Mutation check: disabling the verdict fails the e2e and SQLite tests.
- 2026-12-27: Conflicts CI green (run 52104426511). v2 slice 4 — `syncforge doctor` + `Source::diagnose` (PostgreSQL: cursor index, wal_level, REPLICATION, publication, slot lag/wal_status), checkpoint comparison; publication check shared with cdc_start.

## Defects found (regression test for each, except where stated)
| # | Found by | Defect | Fix | Regression test |
|---|---|---|---|---|
| D1 | first PG round-trip test | A JSON `null` in a json/jsonb column was written as SQL NULL (`jsonb_populate_record` maps JSON null to SQL NULL) — silent data change | json/jsonb columns travel as JSON text and are cast with `(e->>col)::type` | `syncforge-postgres` `text_keys_page_in_bytewise_order_and_round_trip_every_type` (row 'B') |
| D2 | E2E `concurrent_runner_is_refused`, `credentials_never_leak…` | Run-level failures (lock refused, authentication failure during discovery) were only in the stdout report, never in the stderr log | Engine logs `run failed` with error and kind | both E2E tests assert on stderr |
| D3 | E2E `malformed_destination_checkpoint_is_refused` | A malformed checkpoint key was refused without the `--resync` remedy, and a malformed incremental cursor reached PostgreSQL and was reported as an *invalid record* (wrong kind, misleading) | `malformed_checkpoint()` in core for every undecodable stored position; the PG source parses a stored cursor with the same expression `read` uses before resuming | same test (full and incremental cases) |
| D4 | review of the type map + `enum_and_char_keys_page_and_scan` | A PostgreSQL enum key column failed every read (`collations are not supported by type …`): enums are text in the canonical model and were ordered with `COLLATE "C"` | text keys are ordered as `(expr)::text COLLATE "C"` (a no-op relabel for text columns; a `COLLATE "C"` index is still used — verified with EXPLAIN) | same test |
| D5 | security review of error paths | PostgreSQL data errors (SQLSTATE 22/23) quote the rejected value in the primary message (`invalid input value for enum level: "…"`); it reached logs and dead-letter reasons | quoted segments of data-error messages are redacted, except schema object names the server reports in its structured fields | `data_error_values_are_redacted_but_object_names_kept` (unit), `invalid_values_are_record_errors_and_roll_back_the_batch` (real server error) |
| D6 | writing docs/configuration.md (checking the soft-delete semantics against the code) | `soft_delete_column` meant "IS NOT NULL", so a boolean `is_deleted = false` row was **deleted** from the destination — silent data loss for the most common flag style | boolean columns use `IS TRUE`; other types keep `IS NOT NULL` | `boolean_soft_delete_flag_deletes_only_true_rows` (fails on the old code: row 1 became a Delete) |
| D7 | E2E `least_privilege_roles_are_enough` (verifying docs/connectors.md) | A destination role without CREATE on the database could never run, even with the bookkeeping table pre-created: `CREATE SCHEMA IF NOT EXISTS` checks the privilege before the existence; the error gave no remedy | create the bookkeeping objects only when `syncforge.checkpoints` is missing; an authorization failure there carries the remedy | same test (SELECT-only source role, DML-only destination role) |
| D8 | independent pre-release review | The `delete_missing` sweep trusted the destination's key order. A destination that orders keys differently from the source (SQLite decimal keys stored as text, a `NOCASE` unique index, a `WITHOUT ROWID` text primary key) made the merge see live rows as missing and **delete** them | the sweep checks every destination page is in canonical order and refuses before deleting anything; SQLite refuses decimal keys, non-`BINARY` key indexes and non-integer primary-key fallbacks | `sweep_refuses_a_destination_that_orders_keys_differently` (core, fails without the guard), `keys_must_order_and_compare_like_the_source` (SQLite) |
| D9 | independent pre-release review | Checkpoint positions (key and cursor *values*) were written to warn/debug logs | positions are no longer logged; only counts and scopes | none automated (log call sites audited by hand) |
| D10 | independent pre-release review | `json` columns lost key order, whitespace and duplicate keys (parsed into a map); `jsonb` numbers lost digits beyond f64 | `json` travels as exact text; serde_json `arbitrary_precision` keeps jsonb numbers exact | `changes_visible_only_in_text_form_are_applied` (fails without `arbitrary_precision`) |
| D11 | independent pre-release review | The skip-identical-rows guard compared rows with `IS DISTINCT FROM`: a `json` column has no equality operator (every batch failed, 42883), and case-insensitive types/collations (`citext`, `NOCASE`) hid real changes | the guard compares text forms under `COLLATE "C"` (PostgreSQL) / `BINARY` (SQLite) | same test; `case_only_change_in_a_nocase_column_is_applied` (SQLite) |
| D12 | independent pre-release review | A narrower PostgreSQL destination column silently rounded values: `numeric(p,s)` with less scale, `real` for `double precision`, `timestamp(3)` for `timestamp(6)`, `char(n)` padding; different types were accepted | `prepare` refuses destination columns that would alter values, naming the column, both types and the reason | `destination_columns_that_would_alter_values_are_refused` |
| D13 | independent pre-release review | `reconcile` counted soft-deleted source rows as missing from the destination (false difference, exit 3) | the reconcile scan excludes soft-deleted rows | `incremental_picks_up_inserts_updates_and_soft_deletes` (reconcile assertion fails on the old code) |
| D14 | independent pre-release review | After a reconnect, failing to re-take the run lock was final, though the server may still hold it for our own dropped session | the refusal is retried as a connection error; a lock really held by another runner still stops the run once retries are exhausted | none automated (the race needs a half-open TCP session) |
