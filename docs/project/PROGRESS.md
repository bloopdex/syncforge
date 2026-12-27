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
| v1.0.0 | Core engine, canonical model, connector contract, PostgreSQL source+destination, SQLite destination, full + incremental modes, transactional checkpoints, retry/recovery, YAML config, CLI, history, reconciliation, logging, failpoint tests | in progress |
| v2.0.0 | PostgreSQL CDC (pgoutput), transformation pipelines, conflict detection + policies, dead letters, schema evolution policy, HTTP destination, connector contract test suite, doctor | planned |
| v3.0.0 | Parallel streams + partitioned snapshots, bounded-channel backpressure, leases + fencing, metrics endpoint, server-side reconciliation digests, benchmarks | planned |
| v4.0.0 | Bidirectional PG↔PG (origins + commit timestamps), conflict extensibility, management REST API, stable library API, config v2 + migration, packaging | planned |

## Log
- 2026-12-27: Phase 0 research + probes done (docs/research/phase-0-research.md). Architecture drafted.
- 2026-12-27: Engine, state store, PG source/destination, SQLite destination, CLI, 16-test E2E failure suite (commits 45ee257, e42683f).
- 2026-12-27: Benchmark harness (`syncforge-bench`) and baseline. Finding P1 (quadratic text-key paging) fixed with server-side cursors: 1M text-key copy 95.1 s → 14.7 s, reconcile ~6% slower (docs/benchmarks.md).

## Defects found (each has a regression test)
| # | Found by | Defect | Fix | Regression test |
|---|---|---|---|---|
| D1 | first PG round-trip test | A JSON `null` in a json/jsonb column was written as SQL NULL (`jsonb_populate_record` maps JSON null to SQL NULL) — silent data change | json/jsonb columns travel as JSON text and are cast with `(e->>col)::type` | `syncforge-postgres` `text_keys_page_in_bytewise_order_and_round_trip_every_type` (row 'B') |
| D2 | E2E `concurrent_runner_is_refused`, `credentials_never_leak…` | Run-level failures (lock refused, authentication failure during discovery) were only in the stdout report, never in the stderr log | Engine logs `run failed` with error and kind | both E2E tests assert on stderr |
| D3 | E2E `malformed_destination_checkpoint_is_refused` | A malformed checkpoint key was refused without the `--resync` remedy, and a malformed incremental cursor reached PostgreSQL and was reported as an *invalid record* (wrong kind, misleading) | `malformed_checkpoint()` in core for every undecodable stored position; the PG source parses a stored cursor with the same expression `read` uses before resuming | same test (full and incremental cases) |
| D4 | review of the type map + `enum_and_char_keys_page_and_scan` | A PostgreSQL enum key column failed every read (`collations are not supported by type …`): enums are text in the canonical model and were ordered with `COLLATE "C"` | text keys are ordered as `(expr)::text COLLATE "C"` (a no-op relabel for text columns; a `COLLATE "C"` index is still used — verified with EXPLAIN) | same test |
| D5 | security review of error paths | PostgreSQL data errors (SQLSTATE 22/23) quote the rejected value in the primary message (`invalid input value for enum level: "…"`); it reached logs and dead-letter reasons | quoted segments of data-error messages are redacted, except schema object names the server reports in its structured fields | `data_error_values_are_redacted_but_object_names_kept` (unit), `invalid_values_are_record_errors_and_roll_back_the_batch` (real server error) |
| D6 | writing docs/configuration.md (checking the soft-delete semantics against the code) | `soft_delete_column` meant "IS NOT NULL", so a boolean `is_deleted = false` row was **deleted** from the destination — silent data loss for the most common flag style | boolean columns use `IS TRUE`; other types keep `IS NOT NULL` | `boolean_soft_delete_flag_deletes_only_true_rows` (fails on the old code: row 1 became a Delete) |
| D7 | E2E `least_privilege_roles_are_enough` (verifying docs/connectors.md) | A destination role without CREATE on the database could never run, even with the bookkeeping table pre-created: `CREATE SCHEMA IF NOT EXISTS` checks the privilege before the existence; the error gave no remedy | create the bookkeeping objects only when `syncforge.checkpoints` is missing; an authorization failure there carries the remedy | same test (SELECT-only source role, DML-only destination role) |
