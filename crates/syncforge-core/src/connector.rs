//! The connector contract (docs/connectors.md). Core depends only on these traits; connector crates implement
//! them. Every method's guarantees are part of the contract and exercised by the contract test suite.

use crate::Result;
use crate::config::{Mode, StreamConfig};
use crate::model::{Change, Key, Record, Schema};

/// A connector-defined, totally ordered source position, serialized as JSON. Only the connector that produced a
/// position interprets it; the engine stores and passes it back unchanged.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub struct Position(pub serde_json::Value);

impl Position {
    pub fn start() -> Position {
        Position(serde_json::json!({}))
    }
    pub fn get(&self, field: &str) -> Option<&serde_json::Value> {
        self.0.get(field)
    }
    pub fn to_json_string(&self) -> String {
        self.0.to_string()
    }
    pub fn parse(s: &str) -> Result<Position> {
        serde_json::from_str(s)
            .map(Position)
            .map_err(|e| crate::Error::state(format!("stored checkpoint is not valid JSON: {e}")))
    }
}

/// A stream as the engine and connectors see it after discovery.
#[derive(Debug, Clone, PartialEq)]
pub struct StreamBinding {
    pub index: usize,
    pub config: StreamConfig,
    /// The synchronized columns (projection applied) and the key.
    pub schema: Schema,
}

impl StreamBinding {
    /// The checkpoint scope name of this stream (unique per pipeline: destinations are unique).
    pub fn scope(&self) -> &str {
        &self.config.destination
    }
}

/// One read from a source.
#[derive(Debug, Clone, PartialEq)]
pub struct ReadBatch {
    pub changes: Vec<Change>,
    /// The position after the last change of this batch. Valid to checkpoint only once every change of the batch
    /// has been durably applied.
    pub next: Position,
    /// True when the source had nothing beyond `next` at read time.
    pub exhausted: bool,
}

pub trait Source: Send {
    /// Resolves the stream against the source catalog: projected columns, logical types, key. Refuses streams
    /// without a usable key.
    fn discover(&mut self, stream: &StreamConfig, mode: Mode) -> Result<Schema>;

    /// Turns a stored checkpoint (or none) into the position a new run starts reading from. Incremental sources
    /// apply their lookback window here. The default resumes exactly.
    fn resume_position(
        &mut self,
        _binding: &StreamBinding,
        _mode: Mode,
        stored: Option<&Position>,
    ) -> Result<Position> {
        Ok(stored.cloned().unwrap_or_else(Position::start))
    }

    /// Reads the next changes after `from`, at most `limit` (a connector may return more to keep a source
    /// transaction whole). Must not change the source.
    fn read(&mut self, binding: &StreamBinding, mode: Mode, from: &Position, limit: usize) -> Result<ReadBatch>;

    /// Rows with key greater than `after`, ordered by key ascending (canonical order: text bytewise), at most
    /// `limit`. Used by reconciliation and by full-mode delete detection.
    fn scan(&mut self, binding: &StreamBinding, after: Option<&Key>, limit: usize) -> Result<Vec<Record>>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
pub struct Capabilities {
    /// Data and checkpoint commit atomically, so a batch is applied exactly once (I2, I3).
    pub transactional: bool,
    /// Re-applying a change has no additional effect.
    pub idempotent: bool,
    /// The destination itself prevents two concurrent runners (e.g. a PostgreSQL advisory lock).
    pub exclusive_lock: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
pub struct ApplyStats {
    pub upserted: u64,
    pub deleted: u64,
}

pub trait Destination: Send {
    fn capabilities(&self) -> Capabilities;

    /// Takes the pipeline's run lock (held until the destination is dropped). Fails with `ErrorKind::Locked` when
    /// another runner holds it.
    fn lock(&mut self, pipeline: &str) -> Result<()>;

    /// Checks every destination object against its stream schema (exists, has the columns, key is unique) and
    /// installs SyncForge's bookkeeping (the checkpoint table). Never creates or alters user tables.
    fn prepare(&mut self, pipeline: &str, bindings: &[StreamBinding]) -> Result<()>;

    /// The checkpoint committed with the last applied batch of `scope`, if any.
    fn read_checkpoint(&mut self, pipeline: &str, scope: &str) -> Result<Option<Position>>;

    /// Applies `changes` (upserts by key, deletes by key) in order and records `checkpoint` for `scope`. A
    /// transactional destination does both atomically or not at all.
    fn apply(
        &mut self,
        pipeline: &str,
        scope: &str,
        binding: &StreamBinding,
        changes: &[Change],
        checkpoint: &Position,
    ) -> Result<ApplyStats>;

    /// Removes the stored checkpoint of `scope` (resynchronization).
    fn clear_checkpoint(&mut self, pipeline: &str, scope: &str) -> Result<()>;

    /// Same contract as [`Source::scan`], over the destination object.
    fn scan(&mut self, binding: &StreamBinding, after: Option<&Key>, limit: usize) -> Result<Vec<Record>>;
}
