# SyncForge — Maintenance policy

SyncForge 4.0.0 completed its v1 → v4 roadmap on 2026-12-27. It is in **MAINTENANCE** (BloopLab Source of Truth
§15): the goal is to keep it correct and releasable, not to keep adding to it. There is no v5 roadmap.

## Supported versions

- **4.x on `main`** is the only supported line. Fixes go to the latest 4.x release only (also [SECURITY.md](../../SECURITY.md)).
- 1.x–3.x get no fixes. Their upgrade path is the latest 4.x release. The CHANGELOG's "Upgrading from" notes say
  what changes at each major version. From 3.x, configuration files and state stores keep working unchanged.
- If a breaking release is ever authorized, `main` becomes that line first and 4.x moves to a `release/4.x` branch.

## What qualifies as a maintenance fix (patch release, 4.0.Z)

A patch release fixes a defect in what 4.x already promises, and nothing else:

- a broken guarantee (G1–G19 in [guarantees.md](../guarantees.md)): lost, duplicated, altered or leaked data, a
  checkpoint ahead of the data, a refusal that should have happened and did not;
- a crash, hang or wrong exit code in a documented command;
- a security defect (below);
- a compatibility regression (below);
- a documented behavior the implementation does not match (the code or the docs is fixed, whichever is wrong);
- a dependency update needed for an advisory, a build break or a supported platform.

It does **not** include new options, new connectors, new commands, performance work without a reported regression,
or refactoring. A patch never changes the configuration format, the state store format, the library API
(ADR-013) or a documented default.

Every fix needs a regression test that fails before the fix, confirmed by running it against the unfixed code (or
by reverting the fix), or a recorded reason why no test is possible. It gets a row in the defect table of
[PROGRESS.md](PROGRESS.md).

## Security fixes

- Reports arrive through GitHub private vulnerability reporting (enabled on the repository; SECURITY.md).
- Data-integrity defects count as security defects here (SECURITY.md).
- Triage within 7 days. Severity follows impact on data and credentials: a leak of a credential or row value, or
  silent loss or corruption of synchronized data, is high.
- The fix is developed privately, released as a patch, and followed by a GitHub security advisory that names the
  affected versions and the upgrade. Affected releases are not deleted. Their notes may link the advisory.
- `cargo deny check` runs in CI on every push. An advisory against a dependency in use is handled as a security
  fix if it is reachable, or as a dependency update with the reason recorded if it is not.

## Compatibility regressions

A compatibility regression is anything that worked in an earlier 4.x release and fails in a later one: a
configuration that validated, a state store that opened, a library call that compiled, a supported PostgreSQL
version, a platform binary. It is a defect: it is fixed in a patch, with a test that uses the earlier input (a
config file, a state store written by the earlier binary, an API call). It is never resolved by documenting the
new behavior as intended.

Supported PostgreSQL versions are those documented in [connectors.md](../connectors.md) (12+, with feature-specific
minimums); CI tests 18.x on Linux and 17.x on Windows ([testing.md](../testing.md)). Dropping one is a minor-release decision with a CHANGELOG entry, never a patch.

## Validating a patch or release candidate

SyncForge publishes no pre-release tags. A candidate is a commit on `main` that passes all of:

1. Every step of [RELEASE-CHECKLIST.md](../release/RELEASE-CHECKLIST.md). For a patch, step 7 (benchmarks) covers
   at least the scenarios the fix touches, paired against the previous release.
2. The release dry run (`release` workflow, `workflow_dispatch`, from the candidate commit). It builds and
   smoke-tests every binary and the image and publishes nothing.
3. After the tag is published, the `verify-release` workflow against the new tag. It downloads the published
   assets and image, checks them on each platform's own runner, and runs a real PostgreSQL sync. Its run link
   goes in `docs/release/<version>.md`.

A failed step stops the release. Fix forward with a new patch version; a published tag or release is never moved
or deleted.

## When a minor release (4.Y.0) is justified

Only by recorded evidence that a real workload needs a backward-compatible addition: a user request, an issue with
a reproducible case, or a measurement. Examples of evidence: a deployment that needs a connector the contract
supports, a measured bottleneck in a documented workload. "It would be nice" is not evidence. A minor release
needs an ADR when it adds a guarantee, a format or a protocol, and it follows the release checklist in full,
including paired benchmarks against the previous release.

## Before a major evolution (5.0) is even considered

All of the following, recorded before any code:

- a concrete workload that 4.x cannot serve, and why a 4.x minor release cannot serve it;
- the guarantee, format or API that must break, and the migration path for existing state stores and configs;
- research against the tools Phase 0 compared (docs/research/), so the change is not already solved elsewhere;
- an ADR, and an evaluation under the BloopLab Evaluation Framework (Source of Truth §18);
- the owner's explicit authorization.

## Accepted limitations

These are known and documented. They stay unless one of the conditions above applies:

- **Bidirectional delete-and-rewrite divergence (D26).** In a PostgreSQL ↔ PostgreSQL pair, a key that one side
  both deletes and writes while the other side changes it, before either has synchronized, can diverge.
  `reconcile` reports such rows. Fixing it needs tombstones (triggers or delete-tracking tables in user databases),
  which ADR-004 rules out. Documented in ADR-011, configuration.md, guarantees.md (Limits) and the CHANGELOG.
- **Bidirectional pairs only.** No rings or meshes. Commit times are wall-clock times, and clock skew changes which
  write wins, though both sides still agree on which.
- **Delivery is at-least-once with idempotent application**, never exactly-once (guarantees.md).
- **No signed binaries.** Releases ship SHA-256 checksums.
- **Single machine per pipeline.** Run exclusion uses destination-native locks, not multi-machine leases (ADR-006,
  ADR-010).

## Ideas that are not committed roadmap items

These were assessed and not built. They are recorded so they are not mistaken for plans:

- pluggable conflict resolvers (the `latest_applies` seam exists; no workload needs one);
- partitioned copy of a single table (measured about 2× on Linux, inconsistent on Windows; needs contract and
  checkpoint changes);
- an HTTP destination (cannot be transactional; no measured demand);
- more connectors, e.g. MySQL as a source (possible through the published contract and contract suite);
- multi-machine leases, read/write pipelining, server-side reconciliation digests (measured or assessed in v3, no
  need found);
- secret-manager integrations beyond environment variables and files; signed release artifacts.

Any of them would enter only through the minor-release rule above.
