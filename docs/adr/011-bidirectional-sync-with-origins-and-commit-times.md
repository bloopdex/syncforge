# ADR-011 — Bidirectional sync: replication origins stop echoes, commit times pick the winner, deletes always win

*Status: accepted · recorded 2026-12-27*

## Context

v4 pairs two writable PostgreSQL databases, A and B, so a write on either side reaches the other. It is built from
two one-way CDC pipelines, A→B and B→A, so the existing guarantees still hold: the checkpoint commits with the data,
the slot is peeked and advanced, and each run holds a lock. Three problems are new.

1. **Echo.** B→A's change log contains the rows that A→B just wrote into B, and it would send them back to A.
2. **Concurrent writes.** If a row changes on both sides before either side's change is applied, both sides must
   end with the same row.
3. **Deletes.** There are no tombstones, so a missing row cannot say whether it never existed or was deleted.

Options considered:

- **Three-way comparison against ADR-009's row-hash base.** This does not work across two pipelines. Suppose A→B
  wrote row r to B and recorded hash h1. Then B's user changes r, B→A ships that change to A, and A's user changes
  r again. A→B now sees B's row differ from h1 and reports a conflict, but there is none: A's write was made on
  top of B's. The base for A→B would have to change whenever B→A ships a change, which couples the two pipelines'
  bookkeeping.
- **Filter echoes by comparing the row with what was last written.** This needs extra state per row and per side.
  It also misses an echo when a third write lands in between.
- **Replication origins and commit timestamps.** This is how PostgreSQL's own logical replication does it
  (`origin = none`, PG 16), and how pglogical and BDR do it. The writing session declares an origin. PostgreSQL
  records it, with the commit time, for every transaction (`track_commit_timestamp`). The change log can leave out
  changes that carry an origin, and `pg_xact_commit_timestamp_origin(xmin)` tells who last wrote a row and when.
  It is all built into the server, with no bookkeeping tables and no coupling between the two pipelines.

## Decision

- `cdc: { bidirectional: true }` marks a pipeline as one direction of a pair. Its source reads the change log with
  pgoutput's `origin 'none'`, which needs PostgreSQL 16 or later at the source. Every stream resolves conflicts
  with `on_conflict: latest`; that is the default, and other policies are refused.
- Transforms and `delete_missing` are refused in a bidirectional pipeline. Transformed rows would be sent back
  altered, and a snapshot sweep would delete the other side's rows.
- `on_conflict: latest` is valid only in mode cdc and needs a destination with the `latest_wins` capability, which
  PostgreSQL 14 or later has. The destination needs `track_commit_timestamp = on`. It creates the replication
  origin `syncforge:<database>:<pipeline>` and writes under it from every session it opens. It refuses to start if
  the setting is off or the origin functions are not granted.
- CDC changes carry an `Origin`: the source's commit time and whether the source inserted the row. An update that
  moves a row to a new key counts as an insert of the new key. Snapshot rows carry no origin.
- Inside the batch transaction, the destination locks each segment's rows and reads their last writer and commit
  time. It then applies only what `conflict::latest_applies` allows:

  | Incoming change | Destination row | Verdict |
  |---|---|---|
  | delete | any | apply: **deletes always win** |
  | insert or update | written last by this pipeline (its origin, or earlier in this batch) | apply: the source's log is ordered |
  | insert or update | written last by anyone else at time `t` | apply if the source committed after `t`; on an exact tie, the greater row hash wins; unknown `t` counts as oldest |
  | update | absent | skip: the row was deleted here, and that delete wins |
  | insert | absent | apply |
  | snapshot row | absent / written by this pipeline / written by others | apply / apply / skip: pairing never overwrites a row |

- Changes left out are counted as `superseded` in the run statistics; snapshot rows already in place are not.
- A test in `conflict.rs` enumerates every pair of concurrent writes and deletes, at equal and unequal times,
  starting from a shared row or from no row. For each pair it checks that the two sides converge. A second test
  enumerates up to two changes per side in every interleaving and checks that the sides diverge only in the case
  named under Consequences.

## Consequences

- Two databases converge under last-writer-wins whenever each side changes a key at most once per sync window,
  or keeps writing it without deleting it, and a change is never sent back (no echo). The
  end-to-end test F24 shows both, and mutation runs show the test fails without the origin filter or without the
  own-writer check.
- Updates lose to deletes regardless of time. Without tombstones that is the only rule that converges: if an
  update of a deleted row re-inserted it, A and B would disagree whenever the delete was later.
- **Known limit:** when one side both deletes a key and writes it (re-inserts it, or deletes it after writing it)
  while the other side also changes that key, within one sync window, the two sides can end up different. A row
  that is absent cannot say whether it was deleted here or never existed, and recording deletes would need
  triggers or tombstone tables, which ADR-004 rules out. `reconcile` reports such rows; deleting the row on the
  side that should lose (or deleting and re-inserting it on the side that should win) brings them back together.
- The winner is chosen by wall-clock commit time, so the two servers' clocks must be synchronized (NTP). With skew
  `s`, a write up to `s` older can win. Both sides compare the same two commit times, so they still pick the same
  winner; skew changes which write wins, not whether the sides agree. That is the usual last-writer-wins trade-off, and it is documented.
- Pairing, the first run of each direction, fills in rows only one side has. Rows that both sides have but that
  differ are left as they are and show up in `reconcile`. Writes during the pairing window can be missed in one
  direction, so pair while writes are quiet and reconcile afterwards.
- A pair is exactly two databases. Changes applied under an origin are never forwarded, so a chain or ring of
  three would not propagate. A mesh of pairs is out of scope.
- Fixed along the way, for one-way CDC too: when the change log has nothing more, the position moves to the
  server's flushed WAL. Before this, transactions that produced no rows (unpublished tables, filtered origins) kept
  the slot behind and made it retain their WAL.
- Conflict resolution is fixed to these rules. A pluggable resolver can be added behind the same
  `latest_applies` seam if a real workload needs one.
