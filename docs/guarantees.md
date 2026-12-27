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
  between two runs are never seen. That is inherent to snapshot and cursor-based sync. CDC is planned for v2.

## Promises (v1: PostgreSQL source → PostgreSQL or SQLite destination)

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

## What is *not* guaranteed (and what to do about it)

| Limitation | Applies to | Mitigation |
|---|---|---|
| Hard deletes are invisible to cursor-based sync | `incremental` | Use `soft_delete_column`, or run a periodic `full` with `delete_missing: true`. CDC in v2 |
| A transaction that commits *after* newer rows were already read, with an older cursor value, can be missed (late-commit race) | `incremental` | `lookback_secs` re-reads a window each run (default 300 s for temporal cursors). `reconcile` detects misses. Proven by `late_committing_transaction_needs_the_lookback_window` |
| Rows whose cursor is `NULL`, or that move to an *older* cursor value, are not read | `incremental` | Make the cursor `NOT NULL` and set it on every write (trigger or application) |
| A row changed behind the copy position after an interrupted copy is fixed only by the next run | `full` | Each completed run converges. Proven by `source_changes_during_a_full_copy_converge_by_the_next_run` |
| Streams commit independently, so foreign keys *between destination tables* can be violated mid-run | all | Do not enforce cross-table foreign keys on a replica, or make them `DEFERRABLE` and accept per-stream commits |
| Source transactions are not reproduced as units | all | Inherent to v1 (state copy). CDC in v2 applies in source commit order |
| Rows edited directly in the destination are overwritten by the next full run, but not by an incremental run until the source row changes | all | Treat the destination as a replica. `reconcile` shows drift |
| Columns not selected for sync (or extra destination columns) are not compared or touched | all | `reconcile` compares exactly the synchronized columns |
| A dead-letter reason is the database's error message. Rejected values are redacted, but a message may still name the column and type | `on_invalid: dead_letter` | Reasons never include row contents; keys are stored to identify the rows |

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
