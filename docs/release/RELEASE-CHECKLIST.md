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
   (`credentials_never_leak_and_bad_passwords_fail_fast`) and the redaction tests. Confirm private vulnerability
   reporting, which SECURITY.md names, is still enabled
   (`gh api repos/bloopdex/syncforge/private-vulnerability-reporting` → `"enabled":true`).
5. **Format and lint.** `cargo fmt --all --check`; `cargo clippy --workspace --all-targets -- -D warnings`.
6. **Builds.** Release builds for every target: Linux musl x86_64 and arm64, macOS arm64, Windows x86_64, and the
   image (CI `musl` job; the release workflow, dry run first).
7. **Benchmarks.** Run `syncforge-bench` for the scenarios the release could affect. Compare against the previous
   release's binary back to back on the same machine, and record regressions with their reasons.
8. **Documentation.** README, docs/ and examples describe the release as built. CHANGELOG has the version section. Evidence tables
   that carry numbers (testing.md "Tested environments", README status) show this release's numbers.
9. **Secret check.** Scan the tree and history for private keys, tokens and credential-bearing URLs. Only
   synthetic test fixtures may match. The scan must also find those fixtures: a scan that finds nothing has not run (one
   pattern starting with `-` once made `git grep` treat the whole pattern list as an option).
10. **Version.** Workspace version in `Cargo.toml` equals the tag. `Cargo.lock` is updated.
11. **Tag.** An annotated tag `vX.Y.Z` on the release commit, pushed.
12. **GitHub release.** Created by the release workflow: a binary for every target, `SHA256SUMS`, notes from the
    CHANGELOG section, and the container image.
13. **Artifact verification.** Download the published assets into a clean directory, check `SHA256SUMS`, run
    `--version` and `validate` on the examples. Then run the `verify-release` workflow on the tag
    (`gh workflow run verify-release.yml -f tag=vX.Y.Z`): it checks each published binary on its own platform and
    runs a real PostgreSQL sync with the published Linux binaries and image. Record which platforms were run where.
14. **Record.** Write `docs/release/<version>.md`; update `docs/project/PROGRESS.md`, the Logseq pages and the
    BloopLab Source of Truth.
