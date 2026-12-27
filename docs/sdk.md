# Library use and writing connectors

SyncForge is a CLI built on a set of Rust crates. They can be embedded in another program, and new connectors can
be written against the same contract the built-in ones meet.

| Crate | What it holds |
|---|---|
| `syncforge-core` | Configuration, canonical model, connector contract (`Source`, `Destination`), engine, transforms, conflict checks, reconciliation, the contract suite. No database dependency |
| `syncforge-postgres` | `PgSource`, `PgDestination` |
| `syncforge-sqlite` | `SqliteDestination` |
| `syncforge-state` | `SqliteState`, the local state store (`StateStore`) |

The crates are not published to crates.io. Depend on a release tag:

```toml
[dependencies]
syncforge-core = { git = "https://github.com/bloopdex/syncforge", tag = "v4.0.0" }
syncforge-postgres = { git = "https://github.com/bloopdex/syncforge", tag = "v4.0.0" }
syncforge-state = { git = "https://github.com/bloopdex/syncforge", tag = "v4.0.0" }
```

**Stability** ([ADR-013](adr/013-stable-interfaces-in-4x.md)). From 4.0, the configuration file, the CLI, the
management API (`/v1`) and the library modules are stable across 4.x: minor releases only add. Types that will grow
are `#[non_exhaustive]`, so build them with their constructors (`Change::upsert`, `ReadBatch::new`,
`StreamBinding::new`, `Endpoint::new`, `StreamConfig::new`, `PipelineConfig::new`, `CdcConfig::new`) or with
`Default` plus field assignment (`Capabilities`, `ApplyStats`, `RunOptions`), and give `match`es on `Mode`,
`ErrorKind`, `Health`, `OnConflict` and the like a `_` arm that refuses what it does not know.
[`tests/external_connector.rs`](../crates/syncforge-core/tests/external_connector.rs) is a complete connector
written against this API from outside the crate. Pin a tag.

## Embedding

[`crates/syncforge-cli/examples/embed.rs`](../crates/syncforge-cli/examples/embed.rs) (compiled in CI):

```rust
let cfg = config::load(Path::new(&path))?;
let p = &cfg.pipelines[0];
let mut source = PgSource::new(p.source.clone());
let mut destination = PgDestination::new(p.destination.clone());
let mut state = SqliteState::open(&cfg.state)?;
let log = Logger::new(Format::Json, Level::Info);
let report = Engine::new(p, &mut source, &mut destination, &mut state, log).run(RunOptions::default())?;
```

`Engine::run` performs one run with every guarantee of the CLI (docs/guarantees.md): checkpointing, retries,
dead letters, transforms and conflict detection. A configuration can also be built from a string with
`config::parse`, which applies the same validation. `RunReport` carries the status, counts and per-stream
outcomes. `run` returns `Err` only when the run could not be recorded; a failed run is a report whose `status` is
`failed`. `reconcile::compare` is the comparison behind `syncforge reconcile`.

For `parallelism` above 1, give the engine a factory that opens one more source and destination session per
worker: `Engine::new(…).with_workers(&|| Ok((Box::new(PgSource::new(p.source.clone())) as _,
Box::new(PgDestination::new(p.destination.clone())) as _)))`. Without it, such a pipeline is refused.

## Writing a connector

Implement `syncforge_core::connector::Source` or `Destination`. The doc comments on each method are the contract.
The essentials:

**Destination**
- `apply(pipeline, scope, bindings, changes, checkpoint)` applies the changes in order, upserts and deletes by
  key, and records `checkpoint` for `scope`. If `Capabilities::transactional` is true, data and checkpoint
  commit atomically or not at all. That is what makes a batch apply exactly once (ADR-002). `Change::stream`
  indexes `bindings`, and a batch may mix streams. `syncforge_core::segments` splits a batch into runs that can
  each be applied as one set-based statement.
- `read_checkpoint` returns exactly what the last successful `apply` recorded. `clear_checkpoint` forgets it,
  and for a stream scope also forgets the rows tracked for conflict detection.
- `scan` returns rows in canonical key order (text bytewise), and `prepare` refuses tables whose keys would
  order or compare differently. The full-mode delete sweep relies on this (G12).
- Errors carry an `ErrorKind`. `Connection` and `Timeout` are retried. `InvalidRecord` triggers dead-letter
  isolation. `Locked` means another runner holds the pipeline. A value the destination cannot store exactly is
  refused, never altered.
- `capabilities()` states what is promised: `transactional`, `idempotent`, `exclusive_lock`,
  `conflict_detection`, `parallel_apply`, `latest_wins`. For conflict detection, call
  `syncforge_core::conflict::check` inside the batch transaction, with the current row read under lock
  (ADR-009). With `latest_wins`, call `conflict::latest_applies` with the current row and its last writer
  (`Writer::Us` for rows this pipeline wrote, else `Writer::Other(commit time)`), apply only what it allows, and
  count the rest in `ApplyStats::superseded` (ADR-011). With `parallel_apply`, several sessions
  of one run apply different streams at once, and `lock` is also called with `"<pipeline>:<stream scope>"` names:
  each such lock must exclude other sessions like the pipeline lock, be released by `unlock`, and be re-taken
  with every other held lock after a reconnect (ADR-010). The contract suite checks exclusion, not the re-take
  (it cannot drop a connection generically): test that in the connector's own suite.

**Source**
- `discover` resolves a stream's columns, types and key, and refuses what it cannot read faithfully. `read`
  returns changes after an opaque `Position` that only the connector interprets. Build changes with `Change::upsert` and
  `Change::delete`; a change-log source adds `.with_origin(Origin::new(committed_us, inserted))`, the source commit
  time and whether the row was inserted, which `on_conflict: latest` needs. `scan` serves reconciliation
  and the delete sweep, in canonical key order. A source must not modify anything.
- Optional: `cdc_start`, `cdc_read`, `cdc_drop` for `mode: cdc` (ADR-008), and `diagnose` for `syncforge doctor`.

**Register** the connector by its `kind` in the CLI's registry (`make_source` / `make_destination` in
`crates/syncforge-cli/src/main.rs`) and in `SOURCE_KINDS` / `DESTINATION_KINDS` in the configuration module.

## The contract suite

`syncforge_core::contract::destination_suite` checks a destination against the promises above. It covers:
- refusal of missing tables;
- multi-stream batches;
- canonical scan order and paging;
- exact round-trips;
- replays and identical rows;
- atomic rollback of a rejected batch;
- checkpoint clearing and run exclusion;
- conflict detection.

Checks for capabilities a destination does not claim are skipped. Provide a fixture for your system:

```rust
struct MyFixture { /* connection details */ }

impl syncforge_core::contract::DestinationFixture for MyFixture {
    fn destination(&mut self) -> Box<dyn Destination> { /* a new connection */ }
    fn create_table(&mut self, name: &str) { /* id integer key, v text NOT NULL, w text */ }
    fn edit_row(&mut self, table: &str, id: i64, v: Option<&str>) { /* update v, or delete the row */ }
}

#[test]
fn my_destination_meets_the_contract() {
    syncforge_core::contract::destination_suite(&mut MyFixture { /* … */ });
}
```

The built-in destinations run it as `postgres_destination_meets_the_contract` and
`sqlite_destination_meets_the_contract`. Writing it already caught a contract ambiguity: tracked rows are keyed
by the *stream* scope, which the documentation of `clear_checkpoint` now states.
