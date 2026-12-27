# Contributing to SyncForge

Thank you for helping. SyncForge moves other people's data, so the bar is correctness first. Every change must
keep the [guarantees](docs/guarantees.md) true, or change that document in the same pull request.

## Development setup

- Rust stable (see `rust-toolchain.toml`; minimum supported version 1.89).
- PostgreSQL server binaries (`initdb`, `pg_ctl`) for the integration and end-to-end tests: on Linux, the
  `postgresql` package (`/usr/lib/postgresql/<version>/bin`); on Windows or macOS, the official binaries or a
  portable build. No running server is needed, because the tests start their own throwaway clusters.

```sh
export SYNCFORGE_PG_BIN=/usr/lib/postgresql/16/bin   # if initdb is not on PATH
export SYNCFORGE_REQUIRE_PG=1                        # fail instead of skipping database tests
cargo test --workspace
```

## Before you open a pull request

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
SYNCFORGE_REQUIRE_PG=1 cargo test --workspace
cargo deny check            # if you changed dependencies
```

CI runs the same commands on Linux and Windows.

## Rules of the house

- **Tests prove behavior.** A bug fix comes with a test that fails without the fix. A new failure mode comes with
  an end-to-end test (see `crates/syncforge-cli/tests/e2e.rs` and the fault points in
  [docs/testing.md](docs/testing.md)). Never weaken a test to make it pass.
- **No silent data change.** Values must round-trip exactly. If a destination cannot store a value faithfully,
  refuse it with an explanation; never coerce.
- **Nothing secret or sensitive in output.** Never log a credential or a row value. Identify rows by key.
- **Synthetic data only** in tests, fixtures, benchmarks and bug reports. Never commit real credentials, tokens,
  private keys or production datasets.
- **Measure before optimizing.** A performance change includes before/after numbers from `syncforge-bench`, run
  back to back on the same machine ([docs/benchmarks.md](docs/benchmarks.md)).
- **Record decisions.** A change to architecture, guarantees or the public interface adds an ADR in `docs/adr/`.
- **No `unsafe`.** It is forbidden workspace-wide.

## Commit messages

Write what changed and why, in the imperative ("Refuse malformed checkpoints with the remedy"). Reference the
issue if there is one.

## Code of conduct

Participation is governed by the [Code of Conduct](CODE_OF_CONDUCT.md).
