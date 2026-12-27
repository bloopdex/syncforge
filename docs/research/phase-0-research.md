# SyncForge — Phase 0 Research Record

Status: complete (2026-12-27). This record is the basis for the architecture in `docs/architecture.md` and the
ADRs in `docs/adr/`. Statements marked **[probe]** were verified empirically on PostgreSQL 18.7 (Windows 11, the
portable build in `A:\BloopLab\tools`); statements marked **[doc]** come from the cited documentation; the rest
is analysis.

## 1. Problem

Developers who need two independent systems to hold the same data keep rebuilding the same fragile loop:
"select rows changed since last time, write them over there, remember where we stopped". The loop is easy to
write and hard to make correct:

- the "last time" marker is saved before (or independently of) the write, so a crash loses or replays a batch;
- `updated_at > :last` misses rows that commit late with an earlier timestamp, and rows sharing the boundary
  timestamp;
- deletes are invisible to a timestamp query;
- a replayed batch duplicates rows in an append-only destination;
- nobody checks, afterwards, that the two sides actually hold the same data;
- when both sides are writable, an update on one side silently overwrites a concurrent update on the other.

The sibling project Weftcheck recorded the same class of failure for one-shot migrations (a keyset loop that
skipped 99,497 of 200,000 rows while every batch committed). SyncForge is the continuous counterpart: keep data
synchronized over time, with guarantees that are stated per connector and checked by reconciliation.

## 2. Existing solutions

| System | Model | Strengths | Limits relevant to SyncForge |
|---|---|---|---|
| **Debezium** | Log-based CDC connectors (PostgreSQL via pgoutput, MySQL binlog, …) running in Kafka Connect, Debezium Server or embedded engine | Mature log decoding, snapshot + streaming handoff, incremental snapshots (DBLog-style watermarks), schema history | Produces change events; applying them correctly is someone else's sink. Operationally Kafka/JVM-centric. At-least-once delivery; exactly-once only with Kafka transactions (KIP-618) end to end. No reconciliation, no conflict handling. |
| **Kafka Connect** | Distributed connector runtime over Kafka; offsets in Kafka topics; source/sink tasks | Standard connector contract, scaling via tasks, dead-letter queues | Requires a Kafka cluster. Sink offsets committed separately from sink writes unless the sink stores them itself (the "sink-managed offsets" pattern). |
| **Airbyte** | ELT: source/destination containers speaking the Airbyte protocol (JSON messages: RECORD, STATE, LOG); full refresh / incremental append / dedup | Huge connector catalogue, STATE messages as checkpoints, typed schemas | Batch-oriented, analytics destinations; heavy deployment (Docker/Kubernetes); dedup happens in the warehouse after the fact; no bidirectional sync, no conflict model, no reconciliation of source vs destination. |
| **Meltano / Singer** | Taps and targets exchanging JSON lines (SCHEMA, RECORD, STATE) | Simple process contract, state bookmarks | State handling is per-tap and loose; delivery is at-least-once with replays; targets decide idempotency; no verification. |
| **SymmetricDS** | Trigger-based capture into change tables, multi-master, store-and-forward over HTTP | Real bidirectional sync, conflict detection and resolution, many databases | Triggers on every source table (write amplification, DDL coupling), Java server + its own schema in each database, complex configuration. |
| **Bucardo** | Perl daemon, trigger-based, PostgreSQL multi-master | Multi-source sync with conflict strategies | PostgreSQL only, triggers, aging codebase, operational complexity. |
| **PostgreSQL logical replication** | Publication/subscription, pgoutput, replication origins, slots | Native, transactional apply, origin tracking; PG 16 `origin = none` to break loops; PG 18 logs detected conflicts | PostgreSQL → PostgreSQL only; no transformation; a conflict (e.g. duplicate key) stops the subscription until a human intervenes; no reconciliation report; no non-PostgreSQL sinks. |
| **Database-native replication (physical, MySQL binlog replicas)** | Whole-cluster copies | Exact, fast | Homogeneous, whole-instance, read-only replica; not table-level sync between independent applications. |

### 2.1 Mechanisms worth reusing (as ideas, not code)

- **Kafka Connect "sink-managed offsets"** and the Flink/Kafka exactly-once literature: the only robust way to get
  an effectively-once outcome into a transactional destination is to commit the source position *in the same
  transaction* as the data. Everything else is at-least-once plus idempotency.
- **Airbyte/Singer STATE messages**: checkpoints are emitted by the source and must only be persisted after the
  destination has durably processed every record before them.
- **Debezium snapshot → streaming handoff**: start the log position before the snapshot, then replay from that
  position; full row images make the replay converge.
- **DBLog (Netflix, 2019) watermark-based incremental snapshots**: chunked snapshots interleaved with the log,
  without table locks. Noted for a future large-table optimization; SyncForge's first design uses the simpler
  "log position first, then fuzzy snapshot, then replay" handoff (§5.3), which needs no signalling table.
- **PostgreSQL replication origins**: changes applied under `pg_replication_origin_session_setup()` carry an
  origin; a decoding consumer can ask for `origin 'none'` and skip them. This is the native loop breaker for
  bidirectional sync. **[probe]** confirmed on 18.7: with `origin 'none'`, 3 of 4 inserts were returned; the one
  written under the session origin was filtered out.
- **SymmetricDS / pglogical conflict detection**: a conflict is "the destination row was last written by someone
  other than this replication stream"; resolution policies are last-update-wins on commit timestamp, source
  priority, or manual. PostgreSQL exposes the information via `track_commit_timestamp` and
  `pg_xact_commit_timestamp_origin(xmin)`.
- **Anti-entropy / Merkle comparison (Dynamo, Cassandra repair)**: compare datasets by hashing key-range buckets
  and drilling into mismatching buckets only.

## 3. Guarantees — what can honestly be promised

| Term | Meaning | Where SyncForge provides it |
|---|---|---|
| At-most-once | Advance the checkpoint, then process; a crash loses the batch | Never. Forbidden by invariant I2. |
| At-least-once | Process, then advance the checkpoint; a crash replays the batch | Every connector pair. |
| Effectively-once outcome | At-least-once delivery + idempotent application, so a replay has no additional effect | Destinations that upsert by key (PostgreSQL, SQLite, HTTP with idempotency keys). |
| Transactional exactly-once *apply* | Data and checkpoint commit atomically in the destination; no batch is ever applied twice | Transactional destinations that store the checkpoint themselves (PostgreSQL, SQLite). |

"Exactly-once delivery" over a network is not achievable in general (two-generals); SyncForge never claims it.
The guarantee matrix per connector and mode is in `docs/guarantees.md`.

Ordering: changes are applied in source commit order per stream (CDC) or in `(cursor, key)` order (watermark).
There is no global cross-table ordering guarantee in incremental mode; CDC mode preserves transaction order
within a pipeline.

## 4. Engineering hypotheses

- **H1 — the checkpoint belongs to the destination.** If the source position is written into the destination
  in the same transaction as the batch, a crash at any instant leaves (data, checkpoint) consistent, and
  recovery is "read the destination's checkpoint and continue". Test: failpoints at every step of the apply
  path, process killed, rerun, reconcile = equal, no duplicate effects.
- **H2 — a watermark is safe only with a lag window.** `cursor > last` loses rows whose transaction commits
  after a later-timestamped row was read. Re-reading a bounded *lookback* window (`cursor >= last − lag`) plus
  idempotent upserts closes the gap for writers whose transactions are shorter than the lag. CDC removes the
  assumption entirely. Test: an interleaved-commit scenario that loses a row without the lag and not with it.
- **H3 — log-first, fuzzy-snapshot, replay converges** when change events carry full row images (pgoutput with
  default replica identity) and are applied unconditionally in commit order after the snapshot.
- **H4 — reconciliation is cheap enough to run routinely** with bucketed hashes over key order, and it is the
  only honest answer to "did the sync work?" (deletes missed by watermark mode, manual edits, bugs).
- **H5 — distribution is not needed for the target workloads.** A single process with per-stream parallelism
  should saturate PostgreSQL→PostgreSQL on one machine; multi-process coordination is needed for *safety*
  (two schedulers must not run the same pipeline) before it is needed for throughput. To be measured (v3).

## 5. Probes (PostgreSQL 18.7)

1. **pgoutput over SQL** **[probe]**: `pg_logical_slot_peek_binary_changes(slot, NULL, NULL, 'proto_version',
   '1', 'publication_names', 'pub')` returns `B`/`R`/`I`/`U`/`D`/`C` messages with their LSN and xid. *Peek* does
   not consume, so SyncForge can apply, commit the checkpoint, and only then call
   `pg_replication_slot_advance(slot, lsn)` **[probe]** — the slot never moves past unconfirmed data, and a
   crash between apply and advance only causes a replay that the destination checkpoint filters.
2. **Transaction boundaries** **[probe]**: with `upto_nchanges = 1` the peek still returned the whole first
   transaction (5 messages: B, R, I, I, C) — the limit is checked at commit boundaries **[doc]**, so a batch never
   splits a transaction.
3. **Typed batch writes** **[probe]**: `jsonb_populate_recordset(NULL::table, $1::jsonb)` accepts PostgreSQL text
   representations for numeric, bytea (`\x..`), arrays (`{1,2}`), timestamptz, uuid and JSON values, so a whole
   batch is one parameter (no SQL built from values) and the destination's own input functions do the typing.
4. **Server-side row hashing is canonical** **[probe]**: `md5(ROW(t.c1, …)::text)` on a stored row and on
   `jsonb_populate_recordset` of the incoming values with *different* spellings (`1.5` vs `1.50` into
   `numeric(10,2)`) gives the same hash — usable for "is the destination row already identical?" checks.
5. **Session settings matter** **[probe]**: a timestamptz came back as `09:00:00+01` under the server's default
   time zone. Every SyncForge session sets `TimeZone=UTC`, `DateStyle=ISO`, `extra_float_digits=3`,
   `bytea_output=hex`.
6. **Origins break loops** **[probe]**: see §2.1.

## 6. Identified gap and niche

No existing tool in the self-hosted, single-binary space combines:

1. a **checkpoint protocol whose guarantees are stated per connector and proven by failure injection**;
2. **built-in reconciliation** — the engine can prove, with exact keys, whether source and destination agree;
3. **explainable, non-destructive conflict handling** (default: quarantine, never silent overwrite);
4. **no infrastructure** — no Kafka, no JVM, no containers required; state in one embedded SQLite file;
5. **CDC without extensions** (pgoutput, built in) and bidirectional loop prevention via native origins.

Niche statement: *SyncForge is a self-hosted synchronization engine for developers who need two systems to stay
equal, and need to be able to prove it.* It is not a connector catalogue (Airbyte), not an event-streaming
platform (Debezium/Kafka), and not a migration tool (Weftcheck).

Relationship to Weftcheck: Weftcheck moves and verifies data once (migration cut-over); SyncForge keeps it in
sync afterwards. Weftcheck lists CDC/replication as a non-goal, so the two do not overlap. No ecosystem edge is
activated (SOT §7: both sides must define the contract).

## 7. Selected approaches

| Concern | Selected | Rejected (why) |
|---|---|---|
| Language | Rust (single static binary; memory safety; same toolchain as Weftcheck/Vaultline/Recall, so TLS/SQLite patterns are proven in this lab) | Go (equally viable; no lab precedent for DB drivers), Kotlin/JVM (runtime weight contradicts "no infrastructure"), TypeScript (weaker for long-running binary protocol decoding) |
| Concurrency | Synchronous code + OS threads + bounded channels | async/Tokio — adds a runtime and colored functions for no measured gain at the target scale; revisit if a connector needs thousands of concurrent sockets |
| State store | Embedded SQLite (WAL mode) | PostgreSQL (needs a server), files (no transactions), Kafka topics (infrastructure) |
| PostgreSQL CDC | pgoutput via SQL peek/advance functions | Streaming replication protocol (more code, a long-lived socket per slot; no benefit at polling cadences ≥ 100 ms — revisit for latency targets below that), wal2json (extension not always installed), triggers (write amplification, DDL coupling) |
| Incremental mode | Keyset `(cursor, key)` with lookback window | `cursor > last` alone (loses rows, H2), offset paging (skips under concurrent writes) |
| Destination writes | One parameterized statement per batch (`jsonb_populate_recordset`), upsert on key | Row-by-row statements (slow), string-built SQL (injection risk), COPY (no upsert) |
| Checkpoint | In the destination transaction where possible; state store mirrors it | State store only (two-commit gap) |
| Reconciliation | Key-ordered streaming comparison with bucket digests and exact-key drill-down | Count-only checks (miss content drift), full in-memory diff (memory bound) |
| Conflict default | `manual` (quarantine + record) | `source_wins` default (silent destructive overwrite) |
| Distribution | Leases with fencing tokens for single-runner safety; multi-worker only if measured | Raft/etcd/ZooKeeper coordination (no measured need) |

## 8. Technical risks

| Risk | Mitigation |
|---|---|
| A replication slot retains WAL forever if SyncForge stops | `doctor` reports slot lag in bytes; documented `max_slot_wal_keep_size`; `pipeline drop` removes the slot |
| Unchanged TOASTed values arrive as "unchanged" (`u`) in updates | Apply only the columns present; documented; reconciliation detects drift |
| Watermark lag shorter than the longest writer transaction | Documented assumption; reconciliation detects; CDC recommended |
| Schema change mid-run | Relation messages / catalog fingerprints detected; additive changes follow policy, others halt the stream with a named error |
| Wrong replica identity (`NOTHING`) | `doctor` and pipeline start refuse tables without a usable key |
| HTTP destinations are not transactional | At-least-once + idempotency key header; guarantees documented as such |

## 9. Evaluation gate (SOT §18)

| Dimension | Score | Note |
|---|---|---|
| Novelty | 6 | Mechanisms are known; the combination (proven checkpoint protocol + reconciliation + non-destructive conflicts, no infrastructure) is uncovered in this space |
| Usefulness | 7 | Owner runs PostgreSQL (ThornWA) and MySQL (HesabPro) applications; analytics copies and environment sync are recurring needs |
| Engineering depth | 9 | Log decoding, checkpoint protocols, failure injection, reconciliation, conflict resolution, coordination |
| Learning value | 9 | Replication internals, delivery semantics, distributed-systems safety |
| Reusability | 7 | Connector contract, reconciliation and failpoint harness are reusable |
| Difficulty | 8 | High; risk accepted |
| Feasibility | 6 | Large scope for one developer; mitigated by strict version scoping |
| Long-term potential | 8 | Connectors, CDC sources, bidirectional topologies |
| Open-source potential | 7 | Real gap for small teams without Kafka |
| Ecosystem value | 5 | Complements Weftcheck and Vaultline; no edge activated yet |

Average **7.2**, Usefulness 7, Feasibility 6 → **BUILD** (gate: avg ≥ 6.5, Usefulness ≥ 7, Feasibility ≥ 6;
both thresholds met exactly — recorded as a thin margin). Anti-clone check (SOT §5): not "another Kafka" or an
ETL clone — the value is the correctness protocol and verification, not transport or connector count.

## 10. References

- PostgreSQL 18 documentation: Logical Decoding (ch. 47), Logical Replication Message Formats (§54.9),
  Replication Origins (ch. 48), `pg_logical_slot_peek_binary_changes`, `pg_replication_slot_advance`,
  `track_commit_timestamp`, `CREATE SUBSCRIPTION ... origin`.
- Debezium documentation: PostgreSQL connector, snapshots, incremental snapshots.
- A. Andreakis, I. Papapanagiotou, "DBLog: A Watermark Based Change-Data-Capture Framework", Netflix, 2019
  (arXiv:2010.12597).
- Kafka Connect documentation; KIP-618 (exactly-once source connectors); the "sink-managed offsets" pattern.
- Airbyte protocol specification (RECORD/STATE messages); Singer specification.
- SymmetricDS user guide (conflict detection and resolution); Bucardo documentation.
- G. DeCandia et al., "Dynamo: Amazon's Highly Available Key-value Store", SOSP 2007 (anti-entropy, Merkle trees).
- M. Kleppmann, *Designing Data-Intensive Applications*, ch. 5, 9, 11 (replication, consistency, stream processing).
- M. Kleppmann, "How to do distributed locking" (2016) — fencing tokens.
- M. Shapiro et al., "Conflict-free Replicated Data Types", SSS 2011 — evaluated; not applicable to arbitrary
  relational rows without changing application schemas, so SyncForge resolves conflicts by policy instead.
- C. Fidge / F. Mattern, vector clocks — evaluated; PostgreSQL commit timestamps + origins give the needed
  "who wrote last" information for two-node topologies without per-row vector storage.
