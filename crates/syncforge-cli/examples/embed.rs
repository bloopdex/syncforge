//! Embedding SyncForge in another program (docs/sdk.md): load a configuration, run one pipeline in-process and
//! read the report. Run with `cargo run -p syncforge-cli --example embed -- syncforge.yaml`.

use std::path::Path;
use syncforge_core::config;
use syncforge_core::engine::{Engine, RunOptions};
use syncforge_core::log::{Format, Level, Logger};
use syncforge_postgres::{PgDestination, PgSource};
use syncforge_state::SqliteState;

fn main() -> syncforge_core::Result<()> {
    let path = std::env::args().nth(1).unwrap_or_else(|| "syncforge.yaml".into());
    let cfg = config::load(Path::new(&path))?;
    let p = &cfg.pipelines[0];
    // Any Source and Destination implementation works here; these are the built-in PostgreSQL connectors.
    let mut source = PgSource::new(p.source.clone());
    let mut destination = PgDestination::new(p.destination.clone());
    let mut state = SqliteState::open(&cfg.state)?;
    let log = Logger::new(Format::Json, Level::Info);
    let report = Engine::new(p, &mut source, &mut destination, &mut state, log).run(RunOptions::default())?;
    println!(
        "run {} {}: {} upserted, {} deleted",
        report.run,
        report.status.as_str(),
        report.stats.upserted,
        report.stats.deleted
    );
    Ok(())
}
