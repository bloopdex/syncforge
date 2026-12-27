# SyncForge — Completion Handoff

The permanent engineering handoff for SyncForge. Written when the v1 → v4 roadmap closed (2026-12-27) and completed
at the post-release closure the same day. BloopLab's lifecycle is Source of Truth §15 (there is no separate
lifecycle file). Evidence lives in this repository; this page summarizes it and points there.

Markers: **[verified]** observed in this repository, its CI or the published release; **[assumption]** expected but
not tested; **[recommendation]** a judgment for the future, not a fact.

## 1. Status

- **Version:** 4.0.0, released 2026-12-27. Annotated tag `v4.0.0` on `2c6344b`; Latest release. **[verified]**
- **Earlier releases, all 2026-12-27:** 3.0.0 (`41ab493`), 2.0.0 (`8cbdf98`), 1.0.0 (`8823f85`), each with a
  record in [docs/release/](../release/). **[verified]**
- **Lifecycle stage:** MAINTENANCE, under the [maintenance policy](MAINTENANCE.md). No v5 roadmap exists.
- **Repository:** https://github.com/bloopdex/syncforge (public); local `A:\BloopLab\SyncForge`.
- **Release:** https://github.com/bloopdex/syncforge/releases/tag/v4.0.0
- **Artifacts [verified]:** these were downloaded, checked and run (record in
  [4.0.0.md](../release/4.0.0.md#post-release-verification-2026-12-27-closure)):
  - static Linux binaries for x86_64 and arm64 (musl), a macOS arm64 binary, a Windows x86_64 binary, and `SHA256SUMS`;
  - the container image `ghcr.io/bloopdex/syncforge:4.0.0` (also `latest`): linux/amd64 and linux/arm64,
    distroless, user 65532.
- **CI [verified]:**
  - release commit run 52128754641 and tag CI 52129298060: 102 passed, 0 failed, 0 ignored on ubuntu
    (PostgreSQL 18.7) and windows (17.12);
  - release run 52129298058;
  - last docs commit before closure, `e485867`: run 52130134092, success;
  - post-release verification: run 52142844540, success on all six jobs.

## 2. What was built (v1 → v4) [verified]

| Version | Built |
|---|---|
| 1.0.0 | One-way state sync in `full` and `incremental` modes (cursor with a lookback window). Transactional checkpoints in the destination (ADR-002). Lossless canonical value model (ADR-003). PostgreSQL source and destination, SQLite destination, SQLite state store. YAML config, CLI, history, row-level `reconcile`, failpoint crash tests |
| 2.0.0 | PostgreSQL CDC (pgoutput, slot advanced only after the destination commit, ADR-008). Transforms (filter, keyed-hash and redact masks, rename). Conflict detection (`on_conflict: fail`, `dead_letter`; ADR-009). Schema-change detection, `doctor`, `drop-slot`. Destination contract suite and SDK guide |
| 3.0.0 | Concurrent streams (`parallelism`) with per-stream fencing locks (ADR-010), built after measuring 2.0–3.5× headroom |
| 4.0.0 | Bidirectional PostgreSQL ↔ PostgreSQL (replication origins, later commit wins, deletes win; ADR-011). `on_conflict: latest`. `syncforge serve` management API with Prometheus metrics (ADR-012). Library API stable through 4.x (ADR-013). Linux arm64 and macOS arm64 binaries, multi-arch image |

CLI: `validate`, `run`, `status`, `history`, `reconcile`, `dead-letters`, `doctor`, `drop-slot`, `serve`. Seven
crates: core, postgres, sqlite, state, cli, testkit, bench.

## 3. Core engineering problems solved

Cursor-based sync loses late-committing rows, advances checkpoints past unconfirmed writes, rounds values silently
and offers no way to check the result. CDC platforms bring Kafka, JVM or cluster operations far beyond what a
developer needs. SyncForge is one static binary that:

- **Commits the checkpoint with the data**, in the destination's transaction, and treats the destination's
  checkpoint as the truth. A crash at any protocol step resumes without loss (F1, five steps).
- **Refuses anything that would alter data silently**: values that cannot convert exactly, destinations that
  would round values or order keys differently, schema changes, and changed transforms in incremental modes.
- **States each guarantee and tests it** (G1–G19, [guarantees.md](../guarantees.md)). Delivery is at-least-once
  with idempotent application, never called exactly-once.
- **Proves equality afterwards** with `reconcile`, which compares every row and reports keys, never values.
- **Keeps two PostgreSQL databases in step in both directions** without triggers or extra tables in user
  databases, using replication origins and commit timestamps.

## 4. Architecture decisions

ADR-001 Rust, synchronous code, one binary · 002 checkpoint commits with the data · 003 lossless canonical model ·
004 no DDL on user tables · 005 bytewise key order, server-side cursors · 006 destination-native run locks ·
007 v1 scope, one-way sync and full reconciliation · 008 CDC with peek and advance-after-commit · 009 conflict
detection by last-written row hashes · 010 concurrent streams with per-stream locks · 011 bidirectional sync with
origins and commit times · 012 token-guarded management API · 013 stable interfaces in 4.x, no config v2.
Index: [docs/adr/README.md](../adr/README.md).

ADR-002, 004 and 011 matter most for maintenance. 002 is why crashes are safe. 004 is why the bidirectional limit
cannot be patched without breaking a promise. 011 is the bidirectional design and its known limit.

## 5. Important bugs found and fixed [verified]

There were 33 defects, D1–D33, each listed in [PROGRESS.md](PROGRESS.md) with its fix and regression test, or the
reason there is none. Most were found by tests against a real PostgreSQL server or by the independent review
before each release (D8–D14 v1, D15–D19 v2, D20–D25 v3, D26–D33 v4). These would have lost or corrupted data:

- **D1:** a JSON `null` in a json/jsonb column was written as SQL NULL.
- **D6:** a boolean soft-delete flag set to `false` deleted rows.
- **D8:** the delete sweep trusted the destination's key order and could delete live rows.
- **D12:** narrower destination columns rounded values.
- **D15:** a stream added after a CDC snapshot never got its existing rows.
- **D20:** fencing gaps: CDC took no stream locks, and the idle main session could lose the pipeline lock unnoticed.
- **D29:** in a bidirectional pair, a concurrent local insert was overwritten.

The post-release closure found no defect in the released code. It found and fixed two repository issues, neither
in a release artifact:

- the documented vulnerability-reporting channel was disabled on GitHub (enabled 2026-12-27);
- testing.md still showed the v1.0.0 test counts.

## 6. Regression tests [verified]

- **Suite:** 102 tests at 4.0.0, all passing locally (Windows 11, PostgreSQL 18.7; re-run at closure: 102 passed,
  0 failed, 0 ignored) and on CI. A real cluster is required (`SYNCFORGE_REQUIRE_PG=1`); tests never skip silently.
- **Failure scenarios:** 25 (F1–F25, [testing.md](../testing.md)):
  - a crash at every protocol step, including during the CDC snapshot, log apply and concurrent batches;
  - killed connections, statement timeouts, late commits, malformed checkpoints and concurrent runners;
  - bidirectional races (paused with the `pause` failpoint);
  - API authentication.
- **Property and exhaustive tests:**
  - proptest round trips of the canonical model, and reconcile checked against a naive diff;
  - an exhaustive enumeration of bidirectional interleavings (up to two changes per side), which proves that
    divergence happens only in the documented case.
- **Contract tests:** a destination contract suite run against both destinations, and an external-crate connector
  test that uses only the public API.
- **Mutation checks:** for most review fixes, the new test was confirmed by breaking the code it guards, for
  example the echo filter, own-writer detection, API auth, the insert race and lazy origin setup.

**What the suite does not cover.** It does not show that every behavior is tested:

- PostgreSQL 12–16 are documented as supported but untested; CI runs 17 and 18 only. **[assumption]**
- There is no fuzzing (the pgoutput decoder has malformed-message unit tests only), no soak test of a long-running
  CDC pipeline or `serve --every`, and no network partition beyond killed connections.
- D31 (one shared state-store connection in `serve`) and D33 (the container's SIGTERM handling) have no automated
  test.
- The macOS binary was run for `--version` and `validate` only, with no real sync.

## 7. Performance [verified, single machine]

Figures are from one machine (Windows 11, x86_64, local PostgreSQL 18.7 with fsync off, source and destination
in one cluster) unless stated. They compare cases with each other on that machine and are not capacity claims
([benchmarks.md](../benchmarks.md)).

- Full PostgreSQL → PostgreSQL copy of 1M rows: 18.3 s (54.7k rows/s) in the baseline session. Text-key 1M copy:
  95.1 s → 14.7 s after fix P1 (server-side cursors).
- `parallelism: 4` over four tables: about 4× locally, about 2.4× on a Linux hosted runner and about 2.1× on a
  Windows hosted runner.
- Conflict detection: about 1.8–2.1× overwrite (opt-in). `on_conflict: latest`: +37% on a CDC snapshot, +5–8% on
  change batches.
- 4.0.0 against 3.0.0, paired: within noise, except about +30 ms per CDC run with changes (the checkpoint-only
  batch that frees WAL, kept on purpose).

**Limitations:**
- Session-to-session drift on this machine is about ±30%, so only paired, back-to-back runs are comparable.
- fsync was off, and nothing was measured over a real network or on server hardware.

## 8. Security [verified]

**Controls:**
- Credentials come only from environment variables or files. A password in a URL is refused, and URLs are
  redacted in every message. The published binary was re-checked at closure in text and JSON log formats.
- TLS is `verify-full` by default.
- Reports and logs identify rows by key, never by value. Dead-letter reasons redact values.
- The `serve` API:
  - requires a bearer token of at least 16 characters, compared in constant time;
  - refuses a non-loopback address unless `--allow-remote-plaintext` is given;
  - leaves only `/healthz` open.
  The token check is mutation-tested and was exercised again at closure on the published image.
- `unsafe_code` is forbidden.
- `cargo deny` (advisories, bans, licenses, sources) runs in CI. At closure it reported all four ok, with only
  duplicate-version warnings for transitive crates.
- The container image is distroless and non-root.

**Release workflow:**
- Workflow permissions default to `contents: read`.
- Only a tag push publishes: the publish job gets `contents: write` and the image job `packages: write` (D27).
- CI uses `pull_request`, not `pull_request_target`.
- `verify-release` is read-only.

**Secret scans:**
- At closure, every one of the 56 commits was scanned for private keys, GitHub, AWS, Slack, OpenAI, Anthropic and
  Google tokens, credential URLs and quoted passwords. The only matches were the synthetic fixtures
  (`postgres://u:secret@h/db`, `u:pw`).
- No commit contains the owner's private email address, and no `.env`, key or credential file is tracked.
- GitHub secret scanning and push protection are enabled.

**Findings:**
- No security vulnerability has been reported or found in a release.
- At closure, the vulnerability reporting that SECURITY.md describes was disabled on the repository. It was
  enabled, matching the other BloopLab repositories that use it.

## 9. Known limitations (accepted)

- **Bidirectional delete-and-rewrite divergence (D26).** Suppose one side deletes a key and writes it again while
  the other side changes it, before either has synchronized. The two can end up different. `reconcile` reports
  such rows.
  - The exhaustive interleaving test shows this is the only divergent case for up to two changes per side.
  - A fix needs tombstones, meaning triggers or delete-tracking tables in user databases, which ADR-004 rules out.
  - It is documented in ADR-011, configuration.md, guarantees.md (Limits), the CHANGELOG and the release notes.
- **Bidirectional topology and clocks:** pairs only, no rings or meshes. Commit times are wall-clock times; skew
  changes which write wins, but both sides still agree on which.
- **Delivery:** at-least-once with idempotent application.
- **Operation:** one machine per pipeline (destination-native locks, no leases).
- **Releases:** no signed binaries; releases ship SHA-256 checksums.

## 10. Deferred features and why

| Idea | Why it was not built |
|---|---|
| HTTP destination (planned for v2) | It cannot commit data and checkpoint together, so it would weaken G1; no measured demand |
| Partitioned copy of one table | Measured about 2× on Linux and inconsistent on Windows; it needs contract and checkpoint changes |
| Read/write pipelining | The read share was 16–22% of a run, so the gain is bounded |
| Multi-machine leases | No measured need; one machine per pipeline is documented |
| Reconciliation digests | Reconciling 1M rows takes seconds on one host |
| Pluggable conflict resolvers | The `latest_applies` seam exists; no workload needs one |
| Config v2 | Every 4.0 addition is optional, so `version: 1` stays (ADR-013) |

None of these is a commitment. They can come back only through the minor-release rule in
[MAINTENANCE.md](MAINTENANCE.md).

## 11. Reusable capabilities

| Capability | Where | Reusable as-is? | Who could benefit | Extract into a shared library? |
|---|---|---|---|---|
| Portable real-PostgreSQL test clusters (`PgCluster`, `free_port`; initdb + pg_ctl on a free port, no Docker) | `crates/syncforge-testkit/src/lib.rs` (226 lines) | Yes, copied into a Rust project | Any BloopLab tool that must be tested against a real server (Migrail's rule fixtures, if built in Rust) | **No.** Weftcheck already has its own equivalent (`weftcheck-testkit`), and both are small and stable. A shared crate would add cross-repo versioning for about 200 lines. Copy the pattern [recommendation] |
| Failpoints (`SYNCFORGE_FAILPOINT=name:action:nth`, actions exit/error/panic/fatal/pause) | `crates/syncforge-core/src/failpoint.rs` (75 lines) | Yes, by copy | Any tool with a crash-recovery or race protocol (Vaultline-style restores, OpsPilot agents) | **No.** It is too small to be worth a dependency. The `pause` action for deterministic race tests is the part worth copying |
| Connector contract + contract test suite | `crates/syncforge-core/src/connector.rs`, `contract.rs`; `docs/sdk.md` | Pattern only (SyncForge-specific types) | Tools with plug-in connectors or signal contracts (DeployScore's signal inputs) | No. The idea transfers: define the contract and ship one suite every implementation must pass |
| Checkpoint-with-data protocol, peek-and-advance CDC | `crates/syncforge-core/src/engine.rs`, ADR-002, ADR-008 | Pattern only | Any pipeline that must resume exactly: Weftcheck already uses an in-destination ledger | No |
| Exhaustive interleaving check for a merge rule | `crates/syncforge-core/src/conflict.rs` (tests) | Pattern | Any convergence or merge logic (PaperFlow sync, Tallyset reports) | No. It is a test technique |
| Paired benchmark method (old and new binaries back to back, alternating, on one machine; hosted-runner workflow) | `crates/syncforge-bench`, `docs/benchmarks.md`, `.github/workflows/bench.yml` | The method is; the harness is domain-specific | Every BloopLab project with performance claims | No. Write it into each project's benchmark doc |
| Config validation (all problems reported at once, unknown fields and duplicate keys rejected, secrets never inline) | `crates/syncforge-core/src/config.rs`, `secret.rs` | Pattern | Every BloopLab CLI that takes YAML | No |
| Release automation: tag-only publish, dry run by `workflow_dispatch`, musl + macOS + Windows binaries, multi-arch distroless image after publish | `.github/workflows/release.yml`, `Dockerfile` | Yes, with names changed | New Rust tools (BlastRadius would need a Go equivalent) | No. It is a template; copying beats a shared action for one owner |
| Post-release verification of the published bytes on native runners, including a real sync and the image | `.github/workflows/verify-release.yml` | The binary job is generic; the sync job is SyncForge-specific | Every released BloopLab project | No. Copy the binary job [recommendation] |
| 14-step release checklist with an evidence record per release | `docs/release/RELEASE-CHECKLIST.md`, `docs/release/*.md` | Yes | Every BloopLab project | No |

## 12. Lessons learned

**What worked [verified]:**
- Real PostgreSQL clusters in every test run on Linux and Windows. Most data-loss defects were found only against
  a real server.
- An independent, unanchored review before each release. Every review found real defects.
- Measure before building. v3 built only what the headroom justified, and four candidate features were left out
  on evidence.
- Mutation-checking new tests. Several tests would otherwise have passed against the broken code.
- Characterizing a limit rather than over-claiming. The model check turned "converges on every row" into a proven,
  documented boundary before the release.

**What did not work:**
- The first bidirectional design claimed full convergence. Only the exhaustive check caught it.
- A "long session" slowdown on this machine cost time. It came from the local PostgreSQL build, not SyncForge.
- Release smoke tests ran the build output, not the published bytes. The closure added `verify-release` for that.
- A secret scan with the pattern list passed as one `-E` argument silently scanned nothing, because the first
  pattern began with `-----` and git read it as an option. It was caught only because the known fixtures were
  missing from the result.
- A documented security channel was never checked on GitHub until the closure.
- Evidence tables (testing.md) were not refreshed at each release.

## 13. For future BloopLab projects [recommendation]

**Reuse:**
- the real-server test kit pattern;
- failpoints with a `pause` action;
- contract suites;
- paired benchmarks;
- the release checklist with a per-release record;
- tag-only publishing with a dry run, followed by `verify-release` on the published artifacts;
- guarantees written as a numbered, tested list.

**Do not repeat:**
- claiming a guarantee before a model or exhaustive check;
- secret scans that are never shown to find a known positive;
- documenting a GitHub setting without checking it;
- evidence tables that keep old numbers;
- several releases in one day without a soak period: the four releases left no time to observe real use.

## 14. Maintenance policy (summary)

The full policy is [MAINTENANCE.md](MAINTENANCE.md).

- **Supported line:** 4.x on `main` only.
- **Patch releases:**
  - They fix only what 4.x already promises: broken guarantees, crashes, security and compatibility regressions,
    and docs that do not match the code.
  - Each fix needs a regression test that fails before the fix.
  - There are no format, API or default changes.
- **Security fixes:** reported privately, released as a patch, followed by an advisory.
- **Before tagging:** the full release checklist plus a dry run.
- **After tagging:** `verify-release` on the new tag.
- **Minor releases:** only with recorded evidence of a real workload.
- **Major evolution:** needs a workload 4.x cannot serve, a migration path, research, an ADR, an evaluation and
  the owner's authorization.

## 15. Open follow-ups

These are none blocking maintenance, and none is committed.

- Add PostgreSQL 12, 14 and 16 jobs to CI. They are the documented minimums for the base, `on_conflict: latest`
  and bidirectional features. This is a maintenance test addition, not a feature, and the first job to add if a
  user reports an older server. [recommendation]
- Add a regression test for D33 (the image stops on SIGTERM under `--init`) if the image becomes a primary
  deployment path. [recommendation]

## 16. Next BloopLab project (recommendation, not authorized)

The ecosystem was inspected on 2026-12-27:
- **Built and in maintenance:** Recall, ContractLens, Vaultline, Weftcheck, SyncForge and Tallyset, plus the
  personal apps PaperFlow and Blurt.
- **Not yet in the Source of Truth:** OpsPilot (v4.0.0) and SecretFlow (v1.0.0) were also released that day.
- **Unbuilt:** BlastRadius, Migrail, EnvFP, FocusTest, ConfigLang, ArchGraph and DeployScore.

Scores use Source of Truth §18 (1–10).

| Candidate | Novelty | Usefulness | Depth | Learning | Reuse | Difficulty | Feasibility | Long-term | Open source | Ecosystem | Avg |
|---|---|---|---|---|---|---|---|---|---|---|---|
| **BlastRadius** | 7 | 8 | 8 | 8 | 9 | 8 | 6 | 8 | 7 | 10 | **7.9** |
| Migrail | 6 | 7 | 7 | 7 | 6 | 7 | 7 | 7 | 7 | 7 | 6.8 |
| ConfigLang | 5 | 7 | 9 | 9 | 7 | 8 | 6 | 7 | 5 | 8 | 7.1 |

**Recommended: BlastRadius.**
- It passes the gate: average 7.9, Usefulness 8, Feasibility 6.
- It is the next unbuilt project in Source of Truth §19, so there is no discrepancy with the canonical order.
- FocusTest, ArchGraph and DeployScore all depend on its dependency graph. It is also the first consumer of
  ContractLens output.
- The main risk is feasibility: cross-language resolution is hard, and Go is new to BloopLab. Keeping Phase 0 to
  one language (TypeScript, dogfooded on ThornWA) contains it.

**From SyncForge, BlastRadius can reuse:**
- the release checklist, the tag-only release workflow and `verify-release`;
- the paired benchmark method;
- the guarantees-as-tested-list discipline;
- reviews before every release.

**Strongest alternative: Migrail.** It compounds most directly on SyncForge and Weftcheck: PostgreSQL DDL and
locking knowledge, and a real-cluster fixture pattern to prove each rule's lock and rewrite behavior on several
PostgreSQL versions. Choose it if PostgreSQL work should continue first.
- Its weaker novelty reflects existing linters (squawk, strong_migrations, Atlas lint). Its differentiator is
  linking a migration to the deployed application version.
- It feeds only DeployScore.

ConfigLang scores well on depth, but it enters a crowded field (CUE, Pkl, Dhall, KCL), with an anti-clone risk
(Source of Truth §5).

## 17. Where to start

- [README.md](../../README.md): what SyncForge is and how to run it.
- [MAINTENANCE.md](MAINTENANCE.md): what may change, and how.
- [PROGRESS.md](PROGRESS.md): roadmap, log and defects.
- [docs/release/](../release/): one record per release.
- [RELEASE-CHECKLIST.md](../release/RELEASE-CHECKLIST.md): the 14 release steps.
- [testing.md](../testing.md): how to run the suite against a real cluster.
