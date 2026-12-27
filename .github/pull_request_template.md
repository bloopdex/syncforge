## What and why

## How it was tested
<!-- Tests that fail without this change; failure scenarios touched (docs/testing.md); benchmark numbers for performance changes. -->

## Checklist
- [ ] `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `SYNCFORGE_REQUIRE_PG=1 cargo test --workspace`
- [ ] docs/guarantees.md still true (or updated in this PR)
- [ ] No credentials, tokens, private keys or real data anywhere in the diff
- [ ] CHANGELOG.md updated for user-visible changes; ADR added for architectural or interface decisions
