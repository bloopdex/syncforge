# ADR-002 — The checkpoint commits with the data, in the destination

*Status: accepted · recorded 2026-12-27*

## Context

Any sync engine has two commits: the data in the destination and the progress marker somewhere. If they are
separate, a crash between them either replays data (marker behind) or loses it (marker ahead). Kafka Connect
solves this for some sinks with "sink-managed offsets"; Debezium's exactly-once relies on Kafka transactions.

Alternatives: (A) progress only in a local state store, written after the destination commit: at-least-once,
with a replay window and dependence on the local file. (B) progress in the destination, in the same transaction
as the data.

## Decision

(B) for every transactional destination (PostgreSQL, SQLite): each batch's changes and its checkpoint commit in
one transaction (`syncforge.checkpoints` / `_syncforge_checkpoints`). On start, the destination checkpoint is
authoritative, and the local state store, a mirror plus history, is repaired from it. A destination without a
checkpoint, while the state store has one, is refused until `--resync`.

## Consequences

- Exactly-once *apply* per batch, independent of the local file. Losing the state store loses history only.
- SyncForge needs one small bookkeeping table in each destination. This is the only object it ever creates there
  (ADR-004).
- Non-transactional destinations (HTTP, planned) cannot do this; they will be at-least-once with idempotent keys,
  and the guarantees table must say so per connector.
- Proven by crashing at every protocol step (`crash_at_every_protocol_step_then_resume_converges`).
