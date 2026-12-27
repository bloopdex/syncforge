# Guarantees

This page states what SyncForge promises, what it does not, and how each promise is tested. If something here
disagrees with the code, the code is wrong. Please report it.

## Vocabulary

- **Exactly-once apply**: each batch's changes and its checkpoint commit in **one destination transaction**. A
  batch is therefore either fully applied with its checkpoint, or not applied at all. After a crash the batch is
  read again and re-applied, and re-applying is a no-op (writes are upserts/deletes by key, and identical rows are
  not rewritten).
- This is **not** "exactly-once delivery" in the sense of an external observer seeing every source change exactly
  once. SyncForge v1 copies table *states*, not change streams: intermediate versions of a row that changed twice
  between two runs are never seen. That is inherent to snapshot and cursor-based sync. Mode `cdc` (since v2) applies every committed change
  in commit order instead.

## Promises (PostgreSQL source → PostgreSQL or SQLite destination)

| # | Promise | Mechanism | Tested by |
|---|---|---|---|
| G1 | A crash at any point never loses or duplicates an applied change | data + checkpoint in one transaction; resume from the destination's checkpoint | `crash_at_every_protocol_step_then_resume_converges` (5 crash points) |
| G2 | A checkpoint never runs ahead of the data | same transaction; the state store is written only after the commit and repaired from the destination | `destination_checkpoint_is_authoritative_over_the_state_store` |
| G3 | Re-running is safe: replaying a batch changes nothing | upsert/delete by key, skipping rows whose text forms are byte-for-byte equal | `replaying_a_batch_changes_nothing`, `values_round_trip_exactly_and_replays_are_no_ops` |
| G4 | No silent data change in transit | exact canonical model: decimals and jsonb numbers keep every digit, floats round-trip exactly, `json` keeps its exact text, JSON `null` ≠ SQL `NULL`, timestamps in UTC; destination columns that would round, pad or convert (SQLite affinity, narrower PostgreSQL types) are refused | `text_keys_page_in_bytewise_order_and_round_trip_every_type`, `changes_visible_only_in_text_form_are_applied`, `lossy_affinities_are_refused_with_a_remedy`, `destination_columns_that_would_alter_values_are_refused`, `nan_is_refused_not_stored_as_null` |
| G5 | Invalid records are never dropped silently | `on_invalid: fail` (default) stops the stream; `dead_letter` isolates the record by bisection, stores its key and reason, counts it | `invalid_records_fail_or_are_dead_lettered` |
| G6 | A reset or replaced destination is never silently re-filled | destination without a checkpoint + state store with one → refused until `--resync` | `reset_destination_is_detected_and_needs_explicit_resync` |
| G7 | Unreadable state is refused, never guessed or overwritten | integrity check on open; malformed checkpoints are state errors with the remedy | `malformed_destination_checkpoint_is_refused`, `garbage_file_is_refused_not_overwritten` |
| G8 | One runner per pipeline | PostgreSQL session advisory lock (re-taken on reconnect), SQLite file lock; the second runner exits 4 | `concurrent_runner_is_refused`, `second_runner_is_locked_out_until_the_first_disconnects` |
| G9 | Transient failures are retried; permanent ones are not | `Connection`/`Timeout` retried with capped exponential backoff and jitter; auth, schema and data errors fail at once | `transient_failures_are_retried`, `statement_timeouts_are_retried`, `killed_connections_mid_run_still_converge`, `credentials_never_leak_and_bad_passwords_fail_fast` |
| G10 | You can verify the result | `syncforge reconcile` compares every row (soft-deleted source rows are expected to be absent) and names the differing keys | `reconcile_reports_exact_differences` |
| G11 | No DDL, ever | SyncForge never creates, alters or drops your tables. It only creates its own `syncforge.checkpoints` bookkeeping table in a PostgreSQL destination and `_syncforge_checkpoints` in SQLite | `missing_database_is_not_created`, `destination_refuses_tables_it_cannot_upsert_safely` |
| G12 | The delete sweep never deletes a row the source still has | the sweep merges source and destination in canonical key order and refuses if the destination returns keys out of that order; destinations whose keys would order or compare differently are refused at `prepare` | `sweep_refuses_a_destination_that_orders_keys_differently`, `keys_must_order_and_compare_like_the_source` |
| G13 | CDC (`mode: cdc`) applies every committed source change, including deletes, in commit order, and whole source transactions atomically | a batch is a run of whole source transactions applied in one destination transaction with the `@cdc` checkpoint; the replication slot is advanced only to a position the destination has committed, and transactions at or before it are skipped on replay. With `on_invalid: dead_letter`, isolating a bad record can split a transaction | `cdc_applies_logged_changes_in_commit_order`, `cdc_survives_crashes_in_snapshot_and_log_apply` (6 crash points) |
| G14 | CDC never applies an approximation | a lost slot, a slot ahead of the checkpoint, `TRUNCATE`, a dropped or retyped column, a publication filtering rows or columns, or a replica identity that cannot carry the key (including an unchanged out-of-line key value), or a stream added after the snapshot, stops the pipeline with a named error and remedy | `cdc_refuses_what_the_log_cannot_carry`, `cdc_lost_slot_is_refused_until_resync`, `unrepairable_changes_are_refused_until_resync` |
| G15 | A source schema change is never half-synchronized | each stream's column names and types are recorded; an `incremental` or `cdc` run that sees a new or retyped column stops before reading until `--resync` (or the old column list is pinned with `columns:`), so earlier rows are never left without the new column's values | `added_source_column_is_never_half_synchronized` |
| G16 | Transforms are applied consistently, and a changed one is never half-applied | filter, mask and rename are deterministic functions of the source row, applied to every change before it reaches the destination and to the source side of `reconcile`; a row that stops matching the filter is deleted; key columns cannot be masked; in `incremental`/`cdc`, a changed transform or mask key, or rows written before any transform was recorded (an upgrade from 1.x, a lost state store), stops the run until `--resync` | `transforms_filter_mask_and_rename_in_every_mode`, `unrepairable_changes_are_refused_until_resync`, `filters_masks_and_renames`, `refuses_what_it_cannot_do_faithfully` |
| G17 | With conflict detection, a destination edit to a row SyncForge wrote is never overwritten silently | `on_conflict: fail`/`dead_letter`: the hash of each written row is kept in the destination, in the batch's transaction; every later change is checked against the current row under a row lock (ADR-009). A conflict stops the stream, or is dead-lettered with the row left as it is | `destination_edits_are_conflicts_not_silent_overwrites`, `destination_edits_to_tracked_rows_are_conflicts`, `verdicts_follow_the_adr_table` |
| G18 | Concurrent streams keep every per-stream guarantee, and no stream is ever written by two runners | with `parallelism` above 1, each stream runs the same sequential protocol in one worker with its own sessions; every stream is also fenced by its own lock, taken before the stream is touched (in sequential and CDC runs too) and released when it is done, so a second 3.x runner is refused on any stream a worker of this run holds, even if it obtained the pipeline lock; after the workers finish, the main session must still hold the pipeline lock or the run fails. Two streams resolving to the same destination table are refused ([ADR-010](adr/010-concurrent-streams-with-per-stream-locks.md)) | `parallel_streams_converge_and_are_fenced_per_stream` (crash mid-run, held stream lock with and without parallelism), contract suite (stream locks, concurrent applies) |
| G19 | Two paired databases converge, and a change is never sent back to where it came from | `cdc.bidirectional`: the source leaves out changes written under a replication origin, and the destination writes under its own; under `on_conflict: latest` the later commit wins on both sides, an exact tie goes to the greater row hash, deletes always win, and pairing only fills in missing rows. Every pair of concurrent writes and deletes is enumerated in a unit test, and so is the one case that can diverge (a side that both deletes and writes a key while the other side changes it; `reconcile` reports it, see Limits) ([ADR-011](adr/011-bidirectional-sync-with-origins-and-commit-times.md)) | `bidirectional_pair_converges_without_echo`, `latest_converges_for_every_pair_of_concurrent_writes`, `latest_diverges_only_when_a_side_deletes_and_writes_the_same_key`, `latest_verdicts` |

## What is *not* guaranteed (and what to do about it)

| Limitation | Applies to | Mitigation |
|---|---|---|
| Hard deletes are invisible to cursor-based sync | `incremental` | Use `mode: cdc`, `soft_delete_column`, or a periodic `full` with `delete_missing: true` |
| A transaction that commits *after* newer rows were already read, with an older cursor value, can be missed (late-commit race) | `incremental` | `lookback_secs` re-reads a window each run (default 300 s for temporal cursors). `reconcile` detects misses. Proven by `late_committing_transaction_needs_the_lookback_window` |
| Rows whose cursor is `NULL`, or that move to an *older* cursor value, are not read | `incremental` | Make the cursor `NOT NULL` and set it on every write (trigger or application) |
| A row changed behind the copy position after an interrupted copy is fixed only by the next run | `full` | Each completed run converges. Proven by `source_changes_during_a_full_copy_converge_by_the_next_run` |
| Streams commit independently, so foreign keys *between destination tables* can be violated mid-run | all | Do not enforce cross-table foreign keys on a replica, or make them `DEFERRABLE` and accept per-stream commits |
| Source transactions are not reproduced as units | `full`, `incremental` | Inherent to state copy. Use `mode: cdc`, which applies whole transactions in commit order (G13) |
| Rows edited directly in the destination are overwritten by the next full run, but not by an incremental run until the source row changes | `on_conflict: overwrite` (default) | Treat the destination as a replica, or set `on_conflict: fail` or `dead_letter` (G17). `reconcile` shows drift |
| Conflict detection covers only rows SyncForge has written since it was enabled (or since the last `--resync`); rows that were already there are adopted | `on_conflict: fail`, `dead_letter` | Enable it on a fresh destination, or `run --resync` once and review `reconcile` first |
| Columns not selected for sync (or extra destination columns) are not compared or touched | all | `reconcile` compares exactly the synchronized columns |
| A dead-letter reason is the database's error message. Rejected values are redacted, but a message may still name the column and type | `on_invalid: dead_letter` | Reasons never include row contents; keys are stored to identify the rows |
| A replication slot makes the source retain WAL until the next run; a stopped pipeline can fill the source's disk | `cdc` | Run on a schedule (`--every`), monitor the slot's lag (`pg_replication_slots`), set `max_slot_wal_keep_size`, and `syncforge drop-slot` a retired pipeline |
| `TRUNCATE` of a published table stops the pipeline | `cdc` | Re-snapshot with `run --resync`, or publish without truncate (`WITH (publish = 'insert, update, delete')`) |
| One source transaction is held in memory as one batch, however large | `cdc` | Split bulk loads into several transactions |
| Schema-change detection needs the state store: if it is lost, the column list is re-recorded without a check | `incremental`, `cdc` | Keep the state file; after losing it, run `reconcile` |
| A key that one side both deletes and writes while the other side also changes it, before the changes arrive, can end up different on the two sides | `cdc.bidirectional` | Avoid delete-then-reinsert of the same key on both sides at once; `reconcile` lists such rows; delete the row on the side that should lose. Proven by `latest_diverges_only_when_a_side_deletes_and_writes_the_same_key` |
| Commit times are wall-clock times: with clock skew `s`, a write up to `s` older can win (both sides still agree on the winner) | `on_conflict: latest` | Keep the servers' clocks synchronized (NTP) |

## Recovery behavior

| Situation | What happens |
|---|---|
| Process killed mid-run | The next run resumes after the last committed batch. The killed run is recorded as failed ("abandoned") |
| Network drop / server restart | Retried (`retry.max_attempts`); on reconnect the PostgreSQL destination re-takes the run lock before writing |
| Commit outcome unknown (connection lost during `COMMIT`) | Before retrying, the destination checkpoint is re-read: if the batch committed, it is not applied again |
| State file deleted | Recreated. Checkpoints come back from the destination; history starts over |
| State file corrupt | Refused with a named error; the file is left untouched for inspection |
| Destination checkpoint missing or unreadable | Refused; `syncforge run --resync` starts over deliberately |
| Source schema changed | The run stops with a schema error naming the column. The checkpoint is kept, and the run resumes once the destination is adapted (`schema_change_mid_run_stops_cleanly_and_resumes_after_the_fix`) |
| Source column added or retyped (`incremental`, `cdc`) | Stops before reading with a schema error; `run --resync` re-copies with the new columns (G15) |
| Replication slot dropped or replaced | Refused with a state error; `run --resync` takes a new snapshot (G14) |
| Stream added to a `cdc` pipeline, mask key rotated, or state store lost with a transform configured | Refused with a schema error; `run --resync` re-copies (G14, G16) |
