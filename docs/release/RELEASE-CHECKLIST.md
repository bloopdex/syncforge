# Release checklist

Every release follows these steps in order. The evidence for each release (commands, run links, numbers) is
recorded in `docs/release/<version>.md`. A step that cannot be completed stops the release; it is never skipped
silently.

1. **Freeze.** No feature work lands on `main` until the tag is published.
2. **Review.** Read the full diff since the previous tag (`git diff vPREV..HEAD`), looking for unintended changes,
   leftover debug code, and changes to guarantees without matching documentation.
3. **Tests.** `SYNCFORGE_REQUIRE_PG=1 cargo test --workspace` locally, and CI green on the release commit:
   Linux and Windows tests, MSRV, static musl build, cargo deny.
4. **Security.** `cargo deny check` clean. Re-read `docs/security.md` against the changes. Run the leak test
   (`credentials_never_leak_and_bad_passwords_fail_fast`) and the redaction tests.
5. **Format and lint.** `cargo fmt --all --check`; `cargo clippy --workspace --all-targets -- -D warnings`.
6. **Builds.** Release builds for Linux musl and Windows (CI `musl` job; release workflow).
7. **Benchmarks.** Run `syncforge-bench` for the scenarios the release could affect. Compare against the previous
   release's binary back to back on the same machine, and record regressions with their reasons.
8. **Documentation.** README, docs/ and examples describe the release as built. CHANGELOG has the version section.
9. **Secret check.** Scan the tree and history for private keys, tokens and credential-bearing URLs. Only
   synthetic test fixtures may match.
10. **Version.** Workspace version in `Cargo.toml` equals the tag. `Cargo.lock` is updated.
11. **Tag.** An annotated tag `vX.Y.Z` on the release commit, pushed.
12. **GitHub release.** Created by the release workflow: binaries for both targets, `SHA256SUMS`, notes from the
    CHANGELOG section.
13. **Artifact verification.** Download the published assets into a clean directory, check `SHA256SUMS`, run
    `--version` and `validate` on the examples.
14. **Record.** Write `docs/release/<version>.md`; update `docs/project/PROGRESS.md`, the Logseq pages and the
    BloopLab Source of Truth.
