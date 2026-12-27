//! The connector contract (docs/connectors.md). Core depends only on these traits; connector crates implement
//! them. Every method's guarantees are part of the contract and exercised by the contract test suite.

use crate::config::{CdcConfig, Mode, StreamConfig};
use crate::model::{Change, Key, Record, Schema};
use crate::{Error, Result};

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
#[non_exhaustive]
pub struct StreamBinding {
    pub index: usize,
    pub config: StreamConfig,
    /// The synchronized columns (projection applied) and the key.
    pub schema: Schema,
}

impl StreamBinding {
    pub fn new(index: usize, config: StreamConfig, schema: Schema) -> StreamBinding {
        StreamBinding { index, config, schema }
    }
    /// The checkpoint scope name of this stream (unique per pipeline: destinations are unique).
    pub fn scope(&self) -> &str {
        &self.config.destination
    }
}

/// One read from a source.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ReadBatch {
    pub changes: Vec<Change>,
    /// The position after the last change of this batch. Valid to checkpoint only once every change of the batch
    /// has been durably applied.
    pub next: Position,
    /// True when the source had nothing beyond `next` at read time.
    pub exhausted: bool,
}

impl ReadBatch {
    pub fn new(changes: Vec<Change>, next: Position, exhausted: bool) -> ReadBatch {
        ReadBatch {
            changes,
            next,
            exhausted,
        }
    }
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

    /// CDC: makes the change log ready and returns the position from which it holds every committed change. With
    /// `restart`, an existing log position holder (a replication slot) is discarded first. The engine takes its
    /// snapshot only after this returns, so the snapshot plus the log from here cover every change.
    fn cdc_start(&mut self, _cdc: &CdcConfig, _bindings: &[StreamBinding], _restart: bool) -> Result<Position> {
        Err(Error::config("this source does not support mode cdc"))
    }

    /// CDC: the changes of the source transactions committed after `from`, whole transactions in commit order,
    /// with `Change::stream` indexing `bindings`. `from` is durably applied, so the source may release everything
    /// up to it first. Returns at least `limit` changes unless exhausted (more, to keep a transaction whole).
    fn cdc_read(
        &mut self,
        _cdc: &CdcConfig,
        _bindings: &[StreamBinding],
        _from: &Position,
        _limit: usize,
    ) -> Result<ReadBatch> {
        Err(Error::config("this source does not support mode cdc"))
    }

    /// CDC: removes the log position holder, releasing what the source retains for it. False if there was none.
    fn cdc_drop(&mut self, _cdc: &CdcConfig) -> Result<bool> {
        Err(Error::config("this source does not support mode cdc"))
    }

    /// Operational checks beyond discovery (`syncforge doctor`): settings, privileges, retained resources,
    /// missing indexes. Must not change the source.
    fn diagnose(&mut self, _mode: Mode, _cdc: Option<&CdcConfig>, _bindings: &[StreamBinding]) -> Result<Vec<Finding>> {
        Ok(Vec::new())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Health {
    Ok,
    /// Works, but needs attention (cost, risk, a pending action).
    Warn,
    /// A run would fail, or data is at risk.
    Fail,
}

/// One result of `syncforge doctor`.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct Finding {
    pub check: String,
    pub health: Health,
    pub detail: String,
}

impl Finding {
    pub fn new(check: impl Into<String>, health: Health, detail: impl Into<String>) -> Finding {
        Finding {
            check: check.into(),
            health,
            detail: detail.into(),
        }
    }
    /// A failed check from an error, with its hint.
    pub fn from_error(check: impl Into<String>, e: &Error) -> Finding {
        let detail = match &e.hint {
            Some(h) => format!("{} (hint: {h})", e.message),
            None => e.message.clone(),
        };
        Finding::new(check, Health::Fail, detail)
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct Capabilities {
    /// Data and checkpoint commit atomically, so a batch is applied exactly once (I2, I3).
    pub transactional: bool,
    /// Re-applying a change has no additional effect.
    pub idempotent: bool,
    /// The destination itself prevents two concurrent runners (e.g. a PostgreSQL advisory lock).
    pub exclusive_lock: bool,
    /// Streams with `on_conflict` other than `overwrite` are supported: the destination tracks the rows it writes
    /// and calls `conflict::check` in the batch transaction (ADR-009).
    pub conflict_detection: bool,
    /// Several sessions of one run may apply batches of different streams at once (`parallelism` above 1). Such a
    /// destination also takes a lock per stream (`lock` with `"<pipeline>:<stream scope>"`), so a second runner is
    /// kept off every stream a worker is still writing.
    pub parallel_apply: bool,
    /// Streams with `on_conflict: latest` are supported (ADR-011): the destination writes under a replication origin
    /// of the pipeline, reads who last wrote each row and when, and applies what `conflict::latest_applies` allows.
    pub latest_wins: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct ApplyStats {
    pub upserted: u64,
    pub deleted: u64,
    /// Changes left out because the destination row won (`on_conflict: latest`).
    pub superseded: u64,
}

pub trait Destination: Send {
    fn capabilities(&self) -> Capabilities;

    /// Takes a run lock: the pipeline's (`name` is the pipeline name) or, with `parallel_apply`, a stream's
    /// (`"<pipeline>:<stream scope>"`). Each lock is held until released or the destination is dropped, and must
    /// still be held (or be re-taken) after any reconnect before anything is written. Fails with
    /// `ErrorKind::Locked` when another runner holds it.
    fn lock(&mut self, name: &str) -> Result<()>;

    /// Releases a lock taken with `lock` (a stream lock once its stream is done). Default: no-op.
    fn unlock(&mut self, _name: &str) -> Result<()> {
        Ok(())
    }

    /// Checks every destination object against its stream schema (exists, has the columns, key is unique) and
    /// installs SyncForge's bookkeeping (the checkpoint table). Never creates or alters user tables.
    fn prepare(&mut self, pipeline: &str, bindings: &[StreamBinding]) -> Result<()>;

    /// The checkpoint committed with the last applied batch of `scope`, if any.
    fn read_checkpoint(&mut self, pipeline: &str, scope: &str) -> Result<Option<Position>>;

    /// Applies `changes` (upserts by key, deletes by key) in order and records `checkpoint` for `scope`. A
    /// transactional destination does both atomically or not at all. `Change::stream` indexes `bindings`; a
    /// batch may mix streams (CDC applies whole source transactions).
    fn apply(
        &mut self,
        pipeline: &str,
        scope: &str,
        bindings: &[StreamBinding],
        changes: &[Change],
        checkpoint: &Position,
    ) -> Result<ApplyStats>;

    /// Removes the stored checkpoint of `scope` (resynchronization), and for a stream scope the rows tracked for
    /// conflict detection, so a resync adopts every row again.
    fn clear_checkpoint(&mut self, pipeline: &str, scope: &str) -> Result<()>;

    /// Same contract as [`Source::scan`], over the destination object.
    fn scan(&mut self, binding: &StreamBinding, after: Option<&Key>, limit: usize) -> Result<Vec<Record>>;
}
