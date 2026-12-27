# Testing

## Running the tests

```sh
cargo test --workspace                                   # everything
SYNCFORGE_PG_BIN=/usr/lib/postgresql/16/bin cargo test   # point at PostgreSQL binaries if not on PATH
SYNCFORGE_REQUIRE_PG=1 cargo test --workspace            # fail (instead of skip) when PostgreSQL is missing
```

Tests that need PostgreSQL start throwaway clusters with `initdb`/`pg_ctl` (`crates/syncforge-testkit`). Each
cluster runs on a free port, in a temporary directory, with `wal_level=logical` and `fsync=off`. Without
PostgreSQL binaries these tests print `SKIPPED` and pass, **unless** `SYNCFORGE_REQUIRE_PG=1` is set. CI always
sets it, so a skipped database test can never pass CI. All test data is synthetic.

| Layer | Where | What |
|---|---|---|
| Unit + property | `syncforge-core` | canonical model round trips and ordering (proptest), config validation, reconciliation against a naive diff (proptest), batch segmentation, secret redaction, log format |
| State store | `syncforge-state` | migrations, history, crash-abandoned runs, corrupt-file refusal |
| Connector integration | `syncforge-postgres`, `syncforge-sqlite` | every type round trip, bytewise key order, replay no-op, locks, refusals, error classification and redaction |
| End to end | `syncforge-cli/tests/e2e.rs` | the real `syncforge` binary against real clusters, with crash and fault injection |
| Examples | `syncforge-cli/tests/examples.rs` | every shipped example configuration validates |

## Fault injection

`SYNCFORGE_FAILPOINT=<point>:<action>[:<n>]` makes the binary fail at a named step of the batch protocol, on the
`n`-th time the step is reached (default 1). For `error`, each of the first `n` hits fails:

| Point | Where |
|---|---|
| `after_read` | a batch was read, nothing applied |
| `before_apply` | about to send the batch to the destination |
| `before_commit` | the batch is written inside the open destination transaction, not committed |
| `after_apply` | the destination committed; the state store not yet written |
| `after_state` | the state store was written |

Actions:

| Action | Effect |
|---|---|
| `exit` | the process dies immediately (exit code 86), like a kill or power loss |
| `error` | a transient (connection) error, which gets retried |
| `fatal` | a permanent (database) error |
| `panic` | a panic |

## Failure scenarios

Each required failure scenario, and the test that proves the behavior. All of them run in CI.

| # | Scenario | Expected behavior | Test |
|---|---|---|---|
| F1 | Crash during synchronization | Restart resumes after the last committed batch; no loss, no duplicates; the run is recorded as failed | `crash_at_every_protocol_step_then_resume_converges` (5 points) |
| F2 | Restart after partial execution | Resumes mid-copy and mid-delete-sweep | same; `full_mode_propagates_deletes_when_asked` (crash in the sweep) |
| F3 | Source unavailable | Run fails with a connection error, nothing advances | `unavailable_endpoints_fail_cleanly` |
| F4 | Destination unavailable | Same | `unavailable_endpoints_fail_cleanly` |
| F5 | Network interruption | Reconnect, re-take the lock, retry; converges | `killed_connections_mid_run_still_converge`, `transient_failures_are_retried` |
| F6 | Duplicate events | Replayed batches have no effect | `replaying_a_batch_changes_nothing`, `values_round_trip_exactly_and_replays_are_no_ops`, F1 (replays after `after_apply`) |
| F7 | Out-of-order events | Cursor reads are ordered by `(cursor, key)`; late commits are caught by the lookback window; reconciliation rejects out-of-order scans | `late_committing_transaction_needs_the_lookback_window`, `incremental_pages_by_cursor_then_key_and_rewinds_on_resume`, `out_of_order_scan_is_an_error` |
| F8 | Concurrent modifications | Changes during a copy converge by the next run; reconcile names what is pending | `source_changes_during_a_full_copy_converge_by_the_next_run` |
| F9 | Invalid records | Stop (default) or dead-letter with key and reason; valid neighbors still land | `invalid_records_fail_or_are_dead_lettered`, `invalid_values_are_record_errors_and_roll_back_the_batch` |
| F10 | Schema change mid-run | Stops with a schema error naming the column; checkpoint kept; resumes after the fix | `schema_change_mid_run_stops_cleanly_and_resumes_after_the_fix`, `destination_refuses_tables_it_cannot_upsert_safely` |
| F11 | Corrupted checkpoint | Refused with the `--resync` remedy; never guessed | `malformed_destination_checkpoint_is_refused`, `corrupt_checkpoint_is_a_state_error` |
| F12 | Storage failure | Corrupt state file refused and left untouched; missing state file recovered from the destination; unusable state path fails before any write | `destination_checkpoint_is_authoritative_over_the_state_store`, `unusable_state_storage_fails_before_any_write`, `garbage_file_is_refused_not_overwritten` |
| F13 | Interrupted transaction | Uncommitted batch rolls back entirely; retried or resumed | F1 at `before_commit`; `invalid_values_are_record_errors_and_roll_back_the_batch` |
| F14 | Expired or wrong credentials | Authentication error, not retried, no secret in any output or file | `credentials_never_leak_and_bad_passwords_fail_fast` |
| F15 | Connector timeout | Statement timeout is retried with backoff; the run completes | `statement_timeouts_are_retried` |
| F16 | Partial batch failure | A batch commits entirely or not at all; with dead letters, the valid part commits | F1, F9 |
| F17 | Unexpected deletion | Destination rows deleted by hand are restored by the next full run, and reconcile reports them; a destination reset (checkpoint gone) is refused until `--resync` | `reconcile_reports_exact_differences`, `reset_destination_is_detected_and_needs_explicit_resync` |
| F18 | Long interruption | `full` and `incremental` hold no server-side resources between runs, so any outage length resumes from the checkpoint (the lookback window covers late commits, not outage length). `cdc` resumes from its slot, which retains WAL meanwhile; a slot lost during the outage is refused until `--resync` | F1/F3 (resume is independent of elapsed time), F20 |
| F19 | Crash during CDC snapshot or log apply | Resumes the snapshot where it stopped, then the log from the committed position; nothing is lost, duplicated or applied out of order | `cdc_survives_crashes_in_snapshot_and_log_apply` (snapshot + 5 points), `cdc_applies_logged_changes_in_commit_order` (crash before the slot advance) |
| F20 | Replication slot lost or ahead of the checkpoint | Refused with a state error and the `--resync` remedy; `--resync` re-snapshots | `cdc_lost_slot_is_refused_until_resync`, `cdc_applies_logged_changes_in_commit_order` |
| F21 | Source column added between runs | `incremental`/`cdc` stop before reading; `--resync` re-copies every row with the new column | `added_source_column_is_never_half_synchronized` |
| F22 | Destination edited by someone else | With `on_conflict: fail` the stream stops and nothing is overwritten; with `dead_letter` the edited rows are kept and recorded and the rest applies; `--resync` overwrites deliberately | `destination_edits_are_conflicts_not_silent_overwrites`, `destination_edits_to_tracked_rows_are_conflicts` (SQLite) |
| F23 | A second runner (or a stale session) reaches a stream a worker is writing | Refused per stream ("another SyncForge run is writing stream …"); the other streams synchronize; nothing is written twice. Crash during concurrent batches: the next runs converge | `parallel_streams_converge_and_are_fenced_per_stream` (with and without `parallelism`), contract suite |
| F24 | Both databases of a bidirectional pair change the same rows before either change arrives; a row changes twice across two batches | Both converge: later commit wins, deletes win, rows only one side had are filled in at pairing; the next runs read nothing (no echo); superseded changes are counted. A pipeline's own earlier write never makes its later change lose. A row the destination inserts while a batch is being applied is kept, and `doctor` checks the pipeline during the run without a false failure | `bidirectional_pair_converges_without_echo` |
| F25 | Requests reach the management API without its token, with a wrong one, or it is asked to listen on the network in clear text | `401` for every endpoint but `/healthz`; non-loopback addresses and short tokens are refused at start (exit 2); a run started through the API synchronizes and appears in history and metrics | `management_api_runs_reports_and_requires_its_token` |

Other behavior with dedicated tests:
- One runner per pipeline: `concurrent_runner_is_refused`.
- Least-privilege roles: `least_privilege_roles_are_enough`.
- Cross-engine PostgreSQL → SQLite: `postgres_to_sqlite_cross_engine`.
- Enum and `char` keys: `enum_and_char_keys_page_and_scan`.
- Boolean soft deletes: `boolean_soft_delete_flag_deletes_only_true_rows`.
- Transforms (filter, mask, rename) in every mode, with reconcile and a changed transform: `transforms_filter_mask_and_rename_in_every_mode`.
- Diagnostics (`doctor`): cursor index warning, CDC settings, slot and publication health, lost destination checkpoint: `doctor_reports_source_destination_and_checkpoint_health`.
- Destination contract suite (`syncforge_core::contract`), run against PostgreSQL and SQLite: `postgres_destination_meets_the_contract`, `sqlite_destination_meets_the_contract`.

## Tested environments

| Where | OS | PostgreSQL |
|---|---|---|
| Development | Windows 11 x86_64 | 18.7 (portable binaries) |
| CI (ubuntu-latest) | Ubuntu x86_64 | 18.7 (runner preinstalled) — 102 passed, 0 ignored at 4.0.0 (run 52128754641) |
| CI (windows-latest) | Windows Server x86_64 | 17.12 (runner preinstalled) — 102 passed, 0 ignored at 4.0.0 (run 52128754641) |
| Post-release (`verify-release`) | Ubuntu x86_64 and aarch64; macOS arm64 and Windows x86_64 (binary checks only) | 17 (service container): published binaries and image, real sync, `serve` (4.0.0: run 52142844540) |

The connector documentation states PostgreSQL 12+ (14+ for `on_conflict: latest`, 16+ for bidirectional). Only the
versions in this table are tested; older ones are expected to work from the features used, not tested.

## Defects found by these tests

Every defect found during development is listed, with the test that pins it (two log/race fixes have none, and say so), in
`docs/project/PROGRESS.md` (“Defects found”).
