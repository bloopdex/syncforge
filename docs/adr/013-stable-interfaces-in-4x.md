# ADR-013 — What 4.x keeps stable, how it grows without breaking, and why there is no config v2

*Status: accepted · recorded 2026-12-27*

## Context

The roadmap set three goals for v4.0.0: commit to a stable library API, introduce "config v2" with migration,
and package the releases. Until v4, the Rust API could break in any major version. The configuration file and
the CLI were already treated as the public interface.

Two questions:

1. **How can the library API grow without breaking users?** Through v3, adding a field to a public struct
   (`Capabilities.parallel_apply`, `Change.origin`) broke every struct literal outside the crate, so each such
   addition was a major change.
2. **Does the configuration need a version 2?** A new version is only worth having when a change cannot be made
   compatibly: a key whose meaning changes, a default that flips, a key that is removed.

## Decision

**Stable in 4.x** (breaking changes only in 5.0):
- the configuration format (`version: 1`), the CLI (commands, options, exit codes, `--json` fields), and the
  management API's `/v1` paths and JSON fields;
- the library modules `config`, `connector`, `model`, `engine`, `conflict`, `reconcile`, `contract`, `state`,
  `log`, `secret`, and `Error`/`ErrorKind`.

**How it grows:** minor releases only add.
- Types that will gain fields or variants are `#[non_exhaustive]`. Structs: `Change`, `Origin`, `ReadBatch`,
  `StreamBinding`, `Capabilities`, `ApplyStats`, `Finding`, `RunOptions`, `RunReport`, `StreamOutcome`,
  `RunStats`, `DeadLetter`, `StreamReport`, and the configuration structs. Enums: `ErrorKind`, `Health`, `Mode`,
  `OnConflict`, `OnInvalid`, `RunStatus`, `Diff`, `Mask`, `Test`, `Writer`.
- They are built with constructors (`Change::upsert`, `Origin::new`, `ReadBatch::new`, `StreamBinding::new`,
  `Endpoint::new`, `StreamConfig::new`, `PipelineConfig::new`, `CdcConfig::new`) or with `Default` plus field
  assignment (`Capabilities`, `ApplyStats`, `RunOptions`).
- Some types stay exhaustive on purpose: `Op`, `LogicalType`, `Value`, `TlsMode`, and the plain data structs
  `Record`, `Key`, `Schema`, `Column`. A new value type or operation changes what every connector must handle, and
  a new TLS mode is a security decision. Those belong in a major version, where the compiler points at every
  `match` that has to change.
- `crates/syncforge-core/tests/external_connector.rs` is compiled as a separate crate. It implements a source
  and a destination using only this API and runs them under the engine. If a type a connector needs can no
  longer be built from outside, the build fails.

**No config v2.** Every v4 addition is an optional key (`cdc.bidirectional`, `on_conflict: latest`) that
defaults to the 3.x behavior, so every 1.x–3.x file means the same thing under 4.0. A version bump with a
migration command would cost users a step and give them nothing. `version: 1` stays, and validation keeps
rejecting unknown keys and versions. The first incompatible change will introduce `version: 2`, with
`syncforge migrate-config` and a release that reads both.

## Consequences

- Library users and connector authors can take any 4.x minor release without code changes.
- Some construction is wordier (`let mut c = Capabilities::default(); c.transactional = true;`). That is the
  price of adding capabilities without a major release.
- Code that matches the non-exhaustive enums needs a `_` arm. Connectors should refuse what they do not know (an
  unknown `Mode`, for example) rather than guess.
- The "config v2 + migration" roadmap item is closed by this decision, not deferred: there is nothing to
  migrate.
