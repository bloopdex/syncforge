//! The library API as a separate crate sees it (integration tests are compiled as their own crate). An in-memory
//! source and destination are written only against the public, stable API (docs/sdk.md), and run by the engine.
//! If a type a connector needs to build stops being constructible from outside, this stops compiling.

use std::collections::BTreeMap;
use std::path::Path;
use syncforge_core::config::{self, Mode, StreamConfig};
use syncforge_core::connector::{ApplyStats, Capabilities, Destination, Position, ReadBatch, Source, StreamBinding};
use syncforge_core::engine::{Engine, RunOptions};
use syncforge_core::log::{Format, Level, Logger};
use syncforge_core::model::{Change, Column, Key, LogicalType, Op, Record, Schema, Value};
use syncforge_core::state::{MemoryState, RunStatus};
use syncforge_core::{Error, ErrorKind, Result, segments};

fn schema() -> Schema {
    let col = |name: &str, ty| Column {
        name: name.into(),
        ty,
        nullable: false,
        native_type: String::new(),
    };
    Schema {
        columns: vec![col("id", LogicalType::Int), col("v", LogicalType::Text)],
        key: vec![0],
    }
}

fn id(r: &Record) -> i64 {
    match r.values[0] {
        Value::Int(i) => i,
        _ => unreachable!(),
    }
}

/// Rows by id; positions are `{"after": id}`.
struct MemSource(BTreeMap<i64, Record>);

impl Source for MemSource {
    fn discover(&mut self, _: &StreamConfig, mode: Mode) -> Result<Schema> {
        match mode {
            Mode::Full => Ok(schema()),
            m => Err(Error::config(format!("mode {} is not supported", m.as_str()))),
        }
    }
    fn read(&mut self, b: &StreamBinding, _: Mode, from: &Position, limit: usize) -> Result<ReadBatch> {
        let after = from.get("after").and_then(|v| v.as_i64()).unwrap_or(i64::MIN);
        let rows: Vec<&Record> = self.0.range(after + 1..).take(limit).map(|(_, r)| r).collect();
        let next = match rows.last() {
            Some(r) => Position(serde_json::json!({ "after": id(r) })),
            None => from.clone(),
        };
        let exhausted = rows.len() < limit;
        let changes = rows.into_iter().map(|r| Change::upsert(b.index, r.clone())).collect();
        Ok(ReadBatch::new(changes, next, exhausted))
    }
    fn scan(&mut self, _: &StreamBinding, after: Option<&Key>, limit: usize) -> Result<Vec<Record>> {
        let after = after.map(|k| id(&Record { values: k.0.clone() })).unwrap_or(i64::MIN);
        Ok(self.0.range(after + 1..).take(limit).map(|(_, r)| r.clone()).collect())
    }
}

#[derive(Default)]
struct MemDestination {
    rows: BTreeMap<i64, Record>,
    checkpoints: BTreeMap<(String, String), Position>,
    locked: bool,
}

impl Destination for MemDestination {
    fn capabilities(&self) -> Capabilities {
        let mut c = Capabilities::default();
        c.transactional = true;
        c.idempotent = true;
        c.exclusive_lock = true;
        c
    }
    fn lock(&mut self, _: &str) -> Result<()> {
        if self.locked {
            return Err(Error::new(ErrorKind::Locked, "held"));
        }
        self.locked = true;
        Ok(())
    }
    fn prepare(&mut self, _: &str, _: &[StreamBinding]) -> Result<()> {
        Ok(())
    }
    fn read_checkpoint(&mut self, pipeline: &str, scope: &str) -> Result<Option<Position>> {
        Ok(self.checkpoints.get(&(pipeline.into(), scope.into())).cloned())
    }
    fn apply(
        &mut self,
        pipeline: &str,
        scope: &str,
        bindings: &[StreamBinding],
        changes: &[Change],
        checkpoint: &Position,
    ) -> Result<ApplyStats> {
        let mut stats = ApplyStats::default();
        for (_, op, seg) in segments(changes, bindings) {
            for c in seg {
                match op {
                    Op::Upsert => {
                        self.rows.insert(id(&c.record), c.record.clone());
                        stats.upserted += 1;
                    }
                    Op::Delete => {
                        stats.deleted += u64::from(self.rows.remove(&id(&c.record)).is_some());
                    }
                }
            }
        }
        self.checkpoints
            .insert((pipeline.into(), scope.into()), checkpoint.clone());
        Ok(stats)
    }
    fn clear_checkpoint(&mut self, pipeline: &str, scope: &str) -> Result<()> {
        self.checkpoints.remove(&(pipeline.into(), scope.into()));
        Ok(())
    }
    fn scan(&mut self, _: &StreamBinding, after: Option<&Key>, limit: usize) -> Result<Vec<Record>> {
        let after = after.map(|k| id(&Record { values: k.0.clone() })).unwrap_or(i64::MIN);
        Ok(self
            .rows
            .range(after + 1..)
            .take(limit)
            .map(|(_, r)| r.clone())
            .collect())
    }
}

#[test]
fn a_connector_written_outside_the_crate_runs_under_the_engine() {
    let cfg = config::parse(
        "version: 1
pipelines:
  - name: mem
    source: { kind: postgres, url: \"postgres://u@h/db\", tls: disable }
    destination: { kind: sqlite, path: mem.db }
    mode: full
    batch_size: 7
    streams:
      - source: items
",
        Path::new("mem.yaml"),
        Path::new("."),
    )
    .unwrap();
    let p = &cfg.pipelines[0];
    let rows = (1..=50).map(|i| {
        (
            i,
            Record {
                values: vec![Value::Int(i), Value::Text(format!("v{i}"))],
            },
        )
    });
    let mut source = MemSource(rows.collect());
    let mut destination = MemDestination::default();
    let mut state = MemoryState::default();
    let log = Logger::new(Format::Text, Level::Error);
    let report = Engine::new(p, &mut source, &mut destination, &mut state, log)
        .run(RunOptions::default().with_resync(false))
        .unwrap();
    assert_eq!(report.status, RunStatus::Succeeded, "{:?}", report.error);
    assert_eq!(report.stats.upserted, 50);
    assert_eq!(destination.rows, source.0);
}
