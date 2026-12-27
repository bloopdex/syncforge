# ADR-004 — No DDL on user tables

*Status: accepted · recorded 2026-12-27*

## Context

Auto-creating and auto-altering destination tables is convenient, and it is the most common source of
irreversible surprises: wrong types guessed, indexes missing, columns dropped or widened, production schemas
changed by a sync job.

## Decision

SyncForge never creates, alters or drops user tables or databases. It checks each destination table before
writing and refuses, with the reason, when a column is missing or generated, when there is no unique index on
exactly the key, when an unsynchronized `NOT NULL` column has no default, or when an affinity would alter values.
Its only objects are its own bookkeeping table (ADR-002), created only when missing, so a least-privilege role
works when an administrator pre-creates it.

## Consequences

- Users create destination tables themselves, which is one more setup step, documented in the quick start.
- A source schema change stops the run with a schema error and keeps the checkpoint, and the run resumes after the
  destination is adapted (tested). Automatic schema evolution, if ever added (v2), must be opt-in and logged.
