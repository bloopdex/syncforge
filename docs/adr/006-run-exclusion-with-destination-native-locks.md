# ADR-006 — One runner per pipeline, enforced by destination-native locks

*Status: accepted · recorded 2026-12-27 · supersedes the lease design in the research record for v1*

## Context

Two processes applying the same pipeline would interleave batches and checkpoints. The research record proposed
leases with fencing tokens in the state store. In v1, though, the state store is local to each process, so two
processes on two hosts would not see each other's lease. The shared resource is the destination.

## Decision

The destination provides the lock. PostgreSQL uses a session advisory lock `pg_try_advisory_lock(1600082758,
hashtext(pipeline))`, re-taken on every reconnect before any write: if another runner took it during a network
drop, this runner stops. SQLite uses an OS file lock on `<db>.syncforge-<pipeline>.lock`. A second runner exits
with code 4 and the reason. `reconcile` takes the same lock.

## Consequences

- Correct across hosts without coordination infrastructure; locks are released by the server or OS when a process
  dies.
- No fencing token: the lock *is* the session. A runner that lost its session loses its writes with it, because
  each batch is one transaction on that session.
- Multi-worker execution (v3, only if measured need) will need leases with fencing tokens, stored in the
  destination for the same reason.
