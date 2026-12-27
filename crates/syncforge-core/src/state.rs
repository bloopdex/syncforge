//! The state-store contract: execution history, mirrored checkpoints, dead letters. Implemented by
//! `syncforge-state` (SQLite); an in-memory implementation exists for engine unit tests.

use crate::Result;
use crate::connector::Position;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RunStatus {
    Running,
    Succeeded,
    Failed,
}

impl RunStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            RunStatus::Running => "running",
            RunStatus::Succeeded => "succeeded",
            RunStatus::Failed => "failed",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct RunStats {
    pub records_read: u64,
    pub upserted: u64,
    pub deleted: u64,
    pub dead_lettered: u64,
    /// Changes left out because the destination row was written later (`on_conflict: latest`).
    pub superseded: u64,
    pub batches: u64,
    pub retries: u64,
    pub recovered_checkpoints: u64,
}

impl RunStats {
    pub fn add(&mut self, o: &RunStats) {
        self.records_read += o.records_read;
        self.upserted += o.upserted;
        self.deleted += o.deleted;
        self.dead_lettered += o.dead_lettered;
        self.superseded += o.superseded;
        self.batches += o.batches;
        self.retries += o.retries;
        self.recovered_checkpoints += o.recovered_checkpoints;
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DeadLetter {
    pub run: i64,
    pub pipeline: String,
    pub stream: String,
    /// The record key as JSON (keys identify rows; non-key values are not stored).
    pub key: String,
    pub reason: String,
}

pub trait StateStore: Send {
    fn start_run(&mut self, pipeline: &str, mode: &str) -> Result<i64>;
    fn finish_run(&mut self, run: i64, status: RunStatus, stats: &RunStats, error: Option<&str>) -> Result<()>;
    fn checkpoint(&mut self, pipeline: &str, scope: &str) -> Result<Option<Position>>;
    fn save_checkpoint(&mut self, pipeline: &str, scope: &str, position: &Position, run: i64) -> Result<()>;
    fn clear_checkpoint(&mut self, pipeline: &str, scope: &str) -> Result<()>;
    fn dead_letter(&mut self, letter: &DeadLetter) -> Result<()>;
    /// The columns (`name:type`) a stream synchronized at its last run, if recorded.
    fn stream_columns(&mut self, pipeline: &str, scope: &str) -> Result<Option<Vec<String>>>;
    fn save_stream_columns(&mut self, pipeline: &str, scope: &str, columns: &[String]) -> Result<()>;
}

/// In-memory state store for tests.
#[derive(Debug, Default)]
pub struct MemoryState {
    pub runs: Vec<(String, RunStatus, RunStats, Option<String>)>,
    pub checkpoints: std::collections::BTreeMap<(String, String), Position>,
    pub dead_letters: Vec<DeadLetter>,
    pub columns: std::collections::BTreeMap<(String, String), Vec<String>>,
}

impl StateStore for MemoryState {
    fn start_run(&mut self, pipeline: &str, _mode: &str) -> Result<i64> {
        self.runs
            .push((pipeline.into(), RunStatus::Running, RunStats::default(), None));
        Ok(self.runs.len() as i64)
    }
    fn finish_run(&mut self, run: i64, status: RunStatus, stats: &RunStats, error: Option<&str>) -> Result<()> {
        let r = &mut self.runs[run as usize - 1];
        r.1 = status;
        r.2 = stats.clone();
        r.3 = error.map(String::from);
        Ok(())
    }
    fn checkpoint(&mut self, pipeline: &str, scope: &str) -> Result<Option<Position>> {
        Ok(self.checkpoints.get(&(pipeline.into(), scope.into())).cloned())
    }
    fn save_checkpoint(&mut self, pipeline: &str, scope: &str, position: &Position, _run: i64) -> Result<()> {
        self.checkpoints
            .insert((pipeline.into(), scope.into()), position.clone());
        Ok(())
    }
    fn clear_checkpoint(&mut self, pipeline: &str, scope: &str) -> Result<()> {
        self.checkpoints.remove(&(pipeline.into(), scope.into()));
        Ok(())
    }
    fn dead_letter(&mut self, letter: &DeadLetter) -> Result<()> {
        self.dead_letters.push(letter.clone());
        Ok(())
    }
    fn stream_columns(&mut self, pipeline: &str, scope: &str) -> Result<Option<Vec<String>>> {
        Ok(self.columns.get(&(pipeline.into(), scope.into())).cloned())
    }
    fn save_stream_columns(&mut self, pipeline: &str, scope: &str, columns: &[String]) -> Result<()> {
        self.columns.insert((pipeline.into(), scope.into()), columns.to_vec());
        Ok(())
    }
}
