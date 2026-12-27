# SyncForge — Completion Handoff

The permanent engineering handoff for SyncForge, written when the v1 → v4 roadmap closed (2026-12-27). BloopLab's
lifecycle is Source of Truth §15. Evidence lives in this repository; this page summarizes it and points there.

## Status

- **Version:** 4.0.0, released 2026-12-27 (tag `v4.0.0` on `2c6344b`; record in [docs/release/4.0.0.md](../release/4.0.0.md)).
- **Earlier releases, all 2026-12-27:** 3.0.0 (`41ab493`), 2.0.0 (`8cbdf98`) and 1.0.0 (`8823f85`), each with a
  record in `docs/release/`.
- **Lifecycle stage:** MAINTENANCE. The roadmap in [PROGRESS.md](PROGRESS.md) is complete: each v1–v4 item is
  either built or recorded as not built, with its reason.
- **Repository:** https://github.com/bloopdex/syncforge (public); local `A:\BloopLab\SyncForge`.
- **Artifacts:**
  - Static Linux binaries for x86_64 and arm64 (musl), a macOS arm64 binary, a Windows x86_64 binary and `SHA256SUMS`.
  - Container image `ghcr.io/bloopdex/syncforge` (`4.0.0`, `latest`): linux/amd64 and linux/arm64, distroless, non-root.
- **Next step:** maintenance and evidence-driven evolution only. Candidates are under "Open items".

## What was built

- **Engine.** One-way state synchronization in `full`, `incremental` (cursor with a lookback window) and `cdc`
  (PostgreSQL pgoutput) modes. The checkpoint commits in the same destination transaction as the data, and the
  destination's checkpoint is authoritative (ADR-002).
- **Canonical value model.** Every value converts exactly or is refused (ADR-003). Destinations that would alter
  values or order keys differently are refused before anything is written.
- **Connectors:**
  - PostgreSQL: source and destination.
  - SQLite: destination.
  - A documented connector contract with a reusable contract test suite (docs/sdk.md). The library API is stable
    through 4.x (ADR-013).
- **Policies:**
  - transforms: filter, keyed-hash and redact masks, rename;
  - `on_conflict`: overwrite, fail, dead_letter, latest;
  - `on_invalid`: fail, dead_letter;
  - schema-change detection;
  - `delete_missing` sweeps that never trust the destination's key order.
- **Concurrency (v3).** `parallelism: N` runs streams in workers, each stream fenced by its own lock (ADR-010).
- **Bidirectional PostgreSQL ↔ PostgreSQL (v4, ADR-011):**
  - replication origins stop echoes;
  - the later commit wins, and deletes always win;
  - pairing fills in rows that only one side has.
- **Operations:**
  - CLI commands: `validate`, `run`, `status`, `history`, `reconcile`, `dead-letters`, `doctor`, `drop-slot`, `serve`.
  - Row-level `reconcile` that compares every row.
  - The `serve` management API (ADR-012): bearer token, loopback by default, Prometheus `/metrics`, run triggers, scheduling.
  - JSON or text logs that identify rows by key and never by value.

## Core engineering problem

Cursor-based sync loses late-committing rows, advances checkpoints past unconfirmed writes, rounds values silently
and gives no way to check the result. CDC platforms bring Kafka, JVM or cluster operations far beyond what a
developer needs. SyncForge answers this with one static binary that does four things:

- it makes every checkpoint transactional with the data;
- it states each guarantee and tests it (G1–G19, [guarantees.md](../guarantees.md));
- it refuses anything that would alter data silently;
- it can prove equality afterwards with `reconcile`.

## Main technical lessons

- **The destination is the only place a checkpoint can be true.** Every crash test (F1, in five protocol steps)
  depends on the checkpoint committing with the data.
- **Never trust a second system's ordering.** A delete sweep that trusted the destination's key order would have
  deleted live rows (D8). Text keys now compare bytewise everywhere (ADR-005).
- **A lock must be held for as long as the writes it protects.** The v3 review found two fencing gaps (D20, D21).
  The v4 review found a race where a row was absent when read, so no lock covered it (D29).
- **Without tombstones, bidirectional last-writer-wins has a provable limit.** An exhaustive model check of up to
  two changes per side shows divergence only when one side both deletes and writes a key while the other side
  changes it. That limit is documented and characterized rather than patched over (D26).
- **Measure before building.** v3 built only what the headroom numbers justified. Partitioned copy, pipelining,
  leases and digests were measured or assessed, and left unbuilt.
- **Mutation-check new tests.** Several tests were confirmed only by breaking the code they guard, for example the
  origin filter, the own-writer check, the auth check, the insert race and lazy origin setup.

## Architecture decisions

ADR-001 Rust, synchronous code, one binary · 002 checkpoint commits with the data · 003 lossless canonical model ·
004 no DDL on user tables · 005 bytewise key order, server-side cursors · 006 destination-native run locks ·
007 v1 scope, one-way sync and full reconciliation · 008 CDC with peek and advance-after-commit · 009 conflict
detection by last-written row hashes · 010 concurrent streams with per-stream locks · 011 bidirectional sync with
origins and commit times · 012 token-guarded management API · 013 stable interfaces in 4.x, no config v2.
Index: [docs/adr/README.md](../adr/README.md).

## What worked well

- Real PostgreSQL clusters in every test run, on Linux (PostgreSQL 18.7) and Windows (17.12). Most defects were
  found only against a real server.
- Failpoints (`exit`, `error`, `panic`, `pause`) make crash and race tests deterministic.
- An independent, unanchored review before each release. Each review found real defects: D15–D19 (v2), D20–D25
  (v3) and D26–D33 (v4).
- Paired benchmarks against the previous tag, run back to back. They separated real costs (the v4 CDC +30 ms per
  run) from machine drift.
- A release dry run (`workflow_dispatch`) that builds and smoke-tests every binary and the image without
  publishing anything.

## What did not work

- The first bidirectional design claimed convergence "on every row". The model check disproved that claim before
  the release, and the docs were corrected.
- A local "long session" slowdown cost time to diagnose. It came from this machine's PostgreSQL build and was also
  present in v1, so it was not a SyncForge defect.
- The HTTP destination (planned for v2) could not be made transactional and had no measured demand. It was
  deferred.

## Major bugs

There are 33 defects in all, D1–D33, each listed in [PROGRESS.md](PROGRESS.md) with its regression test or the
reason there is none. These would have lost or corrupted data:

- **D6:** a boolean soft-delete flag set to `false` deleted rows.
- **D8:** the delete sweep trusted the destination's key order.
- **D12:** narrower destination columns rounded values.
- **D15:** a stream added after a CDC snapshot never got its existing rows.
- **D29:** in a bidirectional pair, a concurrent local insert was overwritten.

## Regression tests

- 102 tests at 4.0.0, all passing on CI: ubuntu (PostgreSQL 18.7) and windows (PostgreSQL 17.12), 0 failed,
  0 ignored. A real cluster is required (`SYNCFORGE_REQUIRE_PG=1`).
- 25 failure scenarios (F1–F25, [testing.md](../testing.md)):
  - crash at every protocol step, including during CDC snapshot, log apply and concurrent batches;
  - killed connections, statement timeouts, late commits, malformed checkpoints and concurrent runners;
  - bidirectional races; API authentication.
- A property test and exhaustive unit enumerations: convergence for every pair of concurrent writes, and the
  divergence boundary.
- A destination contract suite run against both destinations, and an external-crate connector test that uses
  only the public API.

## Performance results

All figures are from one machine (Windows 11, x86_64, local PostgreSQL 18.7 with fsync off; source and destination
in one cluster). They compare cases with each other on that machine and are not capacity claims
([benchmarks.md](../benchmarks.md)).

- Full PostgreSQL → PostgreSQL copy of 1M rows: 18.3 s (54.7k rows/s) in the baseline session. The text-key 1M
  copy went from 95.1 s to 14.7 s after fix P1.
- `parallelism: 4` over four tables is about 4× faster locally, about 2.4× on a Linux hosted runner and about 2.1×
  on a Windows hosted runner.
- Conflict detection costs about 1.8–2.1× overwrite (opt-in). `on_conflict: latest` costs about +37% on a CDC
  snapshot and +5–8% on change batches.
- 4.0.0 against 3.0.0, paired: within noise, except about +30 ms per CDC run with changes. That is the
  checkpoint-only batch that frees WAL, and it was kept on purpose.

## Security

- Credentials come only from environment variables or files, and URLs are redacted in every message. TLS
  `verify-full` is the default.
- Reports and logs identify rows by key, never by value. Dead-letter reasons redact values.
- The management API:
  - requires a bearer token of at least 16 characters, compared in constant time;
  - refuses a non-loopback address without `--allow-remote-plaintext`;
  - leaves only `/healthz` open.
- `cargo deny` (advisories, bans, licenses, sources) runs in CI. `unsafe_code` is forbidden.
- Secret scans over every commit before each release found only synthetic test fixtures.
- No security vulnerability has been reported or found in a release.

## Open items

These are candidates, not commitments. Each needs a measured need first.

- Bidirectional limits:
  - a key deleted and re-written on one side while the other side changes it can diverge (`reconcile` reports it);
  - pairs only, no rings or meshes;
  - wall-clock commit times.
- Partitioned copy of one table: measured at about 2× on Linux and inconsistent on Windows. It needs contract and
  checkpoint changes.
- Pluggable conflict resolvers behind the `latest_applies` seam.
- More connectors (for example MySQL as a source) through the published contract and contract suite.
- An HTTP destination, which can only be at-least-once.

## Where to start

- [README.md](../../README.md): what SyncForge is and how to run it.
- [PROGRESS.md](PROGRESS.md): roadmap, log and defects.
- [docs/release/](../release/): one record per release.
- [RELEASE-CHECKLIST.md](../release/RELEASE-CHECKLIST.md): the 14 release steps.
- [testing.md](../testing.md): how to run the suite against a real cluster.
