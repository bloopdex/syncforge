//! The SQLite state store (docs/architecture.md §6): one file, WAL mode, `synchronous = FULL`, forward-only
//! schema migrations. A file written by a newer SyncForge, or one that fails SQLite's integrity check, is refused
//! with a named error — never repaired or overwritten silently.

use rusqlite::{Connection, OptionalExtension, params};
use std::path::Path;
use syncforge_core::connector::Position;
use syncforge_core::log::now_rfc3339;
use syncforge_core::state::{DeadLetter, RunStats, RunStatus, StateStore};
use syncforge_core::{Error, Result};

/// Schema version written by this build.
pub const SCHEMA_VERSION: i64 = 2;

const MIGRATIONS: &[&str] = &[
    // 1: initial schema
    "CREATE TABLE runs (
        id INTEGER PRIMARY KEY,
        pipeline TEXT NOT NULL,
        mode TEXT NOT NULL,
        status TEXT NOT NULL,
        started_at TEXT NOT NULL,
        finished_at TEXT,
        stats TEXT,
        error TEXT
    );
    CREATE INDEX runs_pipeline ON runs (pipeline, id);
    CREATE TABLE checkpoints (
        pipeline TEXT NOT NULL,
        scope TEXT NOT NULL,
        position TEXT NOT NULL,
        run INTEGER NOT NULL,
        updated_at TEXT NOT NULL,
        PRIMARY KEY (pipeline, scope)
    );
    CREATE TABLE dead_letters (
        id INTEGER PRIMARY KEY,
        run INTEGER NOT NULL,
        pipeline TEXT NOT NULL,
        stream TEXT NOT NULL,
        record_key TEXT NOT NULL,
        reason TEXT NOT NULL,
        created_at TEXT NOT NULL
    );
    CREATE INDEX dead_letters_pipeline ON dead_letters (pipeline, id);
    CREATE TABLE reconciliations (
        id INTEGER PRIMARY KEY,
        pipeline TEXT NOT NULL,
        created_at TEXT NOT NULL,
        consistent INTEGER NOT NULL,
        report TEXT NOT NULL
    );",
    // 2: the columns each stream synchronized, to detect source schema changes (2.0)
    "CREATE TABLE stream_columns (
        pipeline TEXT NOT NULL,
        scope TEXT NOT NULL,
        columns TEXT NOT NULL,
        PRIMARY KEY (pipeline, scope)
    );",
];

pub struct SqliteState {
    conn: Connection,
}

fn db_err(e: rusqlite::Error) -> Error {
    Error::state(format!("state store: {e}"))
}

#[derive(Debug, Clone)]
pub struct RunRow {
    pub id: i64,
    pub pipeline: String,
    pub mode: String,
    pub status: String,
    pub started_at: String,
    pub finished_at: Option<String>,
    pub stats: serde_json::Value,
    pub error: Option<String>,
}

#[derive(Debug, Clone)]
pub struct CheckpointRow {
    pub pipeline: String,
    pub scope: String,
    pub position: serde_json::Value,
    pub run: i64,
    pub updated_at: String,
}

#[derive(Debug, Clone)]
pub struct DeadLetterRow {
    pub id: i64,
    pub run: i64,
    pub stream: String,
    pub key: String,
    pub reason: String,
    pub created_at: String,
}

impl SqliteState {
    pub fn open(path: &Path) -> Result<SqliteState> {
        if let Some(dir) = path.parent()
            && !dir.as_os_str().is_empty()
        {
            std::fs::create_dir_all(dir)
                .map_err(|e| Error::state(format!("cannot create state directory {}: {e}", dir.display())))?;
        }
        let fresh = !path.exists();
        let conn = Connection::open(path)
            .map_err(|e| Error::state(format!("cannot open state store {}: {e}", path.display())))?;
        restrict_permissions(path);
        let mut s = SqliteState { conn };
        s.init(path, fresh)?;
        Ok(s)
    }

    fn init(&mut self, path: &Path, fresh: bool) -> Result<()> {
        let corrupt = |e: rusqlite::Error| {
            Error::state(format!("state store {} is not a readable SyncForge state file: {e}", path.display()))
                .with_hint("restore it from a backup, or move it aside to start with empty history (destination checkpoints are kept in the destination)")
        };
        self.conn
            .busy_timeout(std::time::Duration::from_secs(10))
            .map_err(db_err)?;
        let check: String = self
            .conn
            .query_row("PRAGMA quick_check", [], |r| r.get(0))
            .map_err(corrupt)?;
        if check != "ok" {
            return Err(Error::state(format!(
                "state store {} failed its integrity check: {check}",
                path.display()
            )));
        }
        self.conn
            .execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON;")
            .map_err(corrupt)?;
        self.conn
            .execute_batch("CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
            .map_err(corrupt)?;
        let version: i64 = self
            .conn
            .query_row("SELECT value FROM meta WHERE key = 'schema_version'", [], |r| {
                r.get::<_, String>(0)
            })
            .optional()
            .map_err(db_err)?
            .map(|v| v.parse().unwrap_or(i64::MAX))
            .unwrap_or(0);
        if version == 0 && !fresh {
            let tables: i64 = self
                .conn
                .query_row("SELECT count(*) FROM sqlite_master WHERE name = 'runs'", [], |r| {
                    r.get(0)
                })
                .map_err(db_err)?;
            if tables > 0 {
                return Err(Error::state(format!(
                    "state store {} has tables but no schema version",
                    path.display()
                )));
            }
        }
        if version > SCHEMA_VERSION {
            return Err(Error::state(format!(
                "state store {} has schema version {version}; this SyncForge understands up to {SCHEMA_VERSION}",
                path.display()
            ))
            .with_hint("use the SyncForge version that wrote it, or a newer one"));
        }
        for (i, m) in MIGRATIONS.iter().enumerate().skip(version as usize) {
            let tx = self.conn.transaction().map_err(db_err)?;
            tx.execute_batch(m).map_err(db_err)?;
            tx.execute(
                "INSERT INTO meta (key, value) VALUES ('schema_version', ?1)
                 ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                params![(i + 1).to_string()],
            )
            .map_err(db_err)?;
            tx.commit().map_err(db_err)?;
        }
        Ok(())
    }

    pub fn runs(&self, pipeline: Option<&str>, limit: usize) -> Result<Vec<RunRow>> {
        self.select_runs(pipeline, None, limit)
    }

    /// The latest run of `pipeline` that succeeded.
    pub fn last_succeeded(&self, pipeline: &str) -> Result<Option<RunRow>> {
        Ok(self.select_runs(Some(pipeline), Some("succeeded"), 1)?.pop())
    }

    fn select_runs(&self, pipeline: Option<&str>, status: Option<&str>, limit: usize) -> Result<Vec<RunRow>> {
        let mut st = self
            .conn
            .prepare(
                "SELECT id, pipeline, mode, status, started_at, finished_at, stats, error FROM runs
                 WHERE (?1 IS NULL OR pipeline = ?1) AND (?3 IS NULL OR status = ?3) ORDER BY id DESC LIMIT ?2",
            )
            .map_err(db_err)?;
        let rows = st
            .query_map(params![pipeline, limit as i64, status], |r| {
                let stats: Option<String> = r.get(6)?;
                Ok(RunRow {
                    id: r.get(0)?,
                    pipeline: r.get(1)?,
                    mode: r.get(2)?,
                    status: r.get(3)?,
                    started_at: r.get(4)?,
                    finished_at: r.get(5)?,
                    stats: stats
                        .and_then(|s| serde_json::from_str(&s).ok())
                        .unwrap_or(serde_json::Value::Null),
                    error: r.get(7)?,
                })
            })
            .map_err(db_err)?;
        rows.collect::<rusqlite::Result<Vec<_>>>().map_err(db_err)
    }

    pub fn checkpoints(&self, pipeline: Option<&str>) -> Result<Vec<CheckpointRow>> {
        let mut st = self
            .conn
            .prepare(
                "SELECT pipeline, scope, position, run, updated_at FROM checkpoints
                 WHERE ?1 IS NULL OR pipeline = ?1 ORDER BY pipeline, scope",
            )
            .map_err(db_err)?;
        let rows = st
            .query_map(params![pipeline], |r| {
                let pos: String = r.get(2)?;
                Ok(CheckpointRow {
                    pipeline: r.get(0)?,
                    scope: r.get(1)?,
                    position: serde_json::from_str(&pos).unwrap_or(serde_json::Value::String(pos)),
                    run: r.get(3)?,
                    updated_at: r.get(4)?,
                })
            })
            .map_err(db_err)?;
        rows.collect::<rusqlite::Result<Vec<_>>>().map_err(db_err)
    }

    pub fn dead_letters(&self, pipeline: &str, limit: usize) -> Result<Vec<DeadLetterRow>> {
        let mut st = self
            .conn
            .prepare(
                "SELECT id, run, stream, record_key, reason, created_at FROM dead_letters
                 WHERE pipeline = ?1 ORDER BY id DESC LIMIT ?2",
            )
            .map_err(db_err)?;
        let rows = st
            .query_map(params![pipeline, limit as i64], |r| {
                Ok(DeadLetterRow {
                    id: r.get(0)?,
                    run: r.get(1)?,
                    stream: r.get(2)?,
                    key: r.get(3)?,
                    reason: r.get(4)?,
                    created_at: r.get(5)?,
                })
            })
            .map_err(db_err)?;
        rows.collect::<rusqlite::Result<Vec<_>>>().map_err(db_err)
    }

    pub fn save_reconciliation(&mut self, pipeline: &str, consistent: bool, report: &serde_json::Value) -> Result<i64> {
        self.conn
            .execute(
                "INSERT INTO reconciliations (pipeline, created_at, consistent, report) VALUES (?1, ?2, ?3, ?4)",
                params![pipeline, now_rfc3339(), consistent, report.to_string()],
            )
            .map_err(db_err)?;
        Ok(self.conn.last_insert_rowid())
    }

    /// Marks runs left `running` by a crashed process as failed, so history never shows a dead run as active.
    pub fn close_abandoned_runs(&mut self, pipeline: &str) -> Result<usize> {
        self.conn
            .execute(
                "UPDATE runs SET status = 'failed', finished_at = ?2,
                    error = 'abandoned: the process stopped before finishing (crash or kill)'
                 WHERE pipeline = ?1 AND status = 'running'",
                params![pipeline, now_rfc3339()],
            )
            .map_err(db_err)
    }
}

#[cfg(unix)]
fn restrict_permissions(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    // The state file holds dead-letter keys and error text; readable by its owner only.
    let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
}

#[cfg(not(unix))]
fn restrict_permissions(_: &Path) {}

impl StateStore for SqliteState {
    fn start_run(&mut self, pipeline: &str, mode: &str) -> Result<i64> {
        self.close_abandoned_runs(pipeline)?;
        self.conn
            .execute(
                "INSERT INTO runs (pipeline, mode, status, started_at) VALUES (?1, ?2, 'running', ?3)",
                params![pipeline, mode, now_rfc3339()],
            )
            .map_err(db_err)?;
        Ok(self.conn.last_insert_rowid())
    }

    fn finish_run(&mut self, run: i64, status: RunStatus, stats: &RunStats, error: Option<&str>) -> Result<()> {
        let stats = serde_json::to_string(stats).map_err(|e| Error::internal(e.to_string()))?;
        self.conn
            .execute(
                "UPDATE runs SET status = ?2, finished_at = ?3, stats = ?4, error = ?5 WHERE id = ?1",
                params![run, status.as_str(), now_rfc3339(), stats, error],
            )
            .map_err(db_err)?;
        Ok(())
    }

    fn checkpoint(&mut self, pipeline: &str, scope: &str) -> Result<Option<Position>> {
        let s: Option<String> = self
            .conn
            .query_row(
                "SELECT position FROM checkpoints WHERE pipeline = ?1 AND scope = ?2",
                params![pipeline, scope],
                |r| r.get(0),
            )
            .optional()
            .map_err(db_err)?;
        s.map(|s| Position::parse(&s)).transpose()
    }

    fn save_checkpoint(&mut self, pipeline: &str, scope: &str, position: &Position, run: i64) -> Result<()> {
        self.conn
            .execute(
                "INSERT INTO checkpoints (pipeline, scope, position, run, updated_at) VALUES (?1, ?2, ?3, ?4, ?5)
                 ON CONFLICT (pipeline, scope) DO UPDATE
                 SET position = excluded.position, run = excluded.run, updated_at = excluded.updated_at",
                params![pipeline, scope, position.to_json_string(), run, now_rfc3339()],
            )
            .map_err(db_err)?;
        Ok(())
    }

    fn clear_checkpoint(&mut self, pipeline: &str, scope: &str) -> Result<()> {
        self.conn
            .execute(
                "DELETE FROM checkpoints WHERE pipeline = ?1 AND scope = ?2",
                params![pipeline, scope],
            )
            .map_err(db_err)?;
        Ok(())
    }

    fn stream_columns(&mut self, pipeline: &str, scope: &str) -> Result<Option<Vec<String>>> {
        let s: Option<String> = self
            .conn
            .query_row(
                "SELECT columns FROM stream_columns WHERE pipeline = ?1 AND scope = ?2",
                params![pipeline, scope],
                |r| r.get(0),
            )
            .optional()
            .map_err(db_err)?;
        s.map(|s| serde_json::from_str(&s).map_err(|e| Error::state(format!("state store: stream columns: {e}"))))
            .transpose()
    }

    fn save_stream_columns(&mut self, pipeline: &str, scope: &str, columns: &[String]) -> Result<()> {
        let json = serde_json::to_string(columns).map_err(|e| Error::internal(e.to_string()))?;
        self.conn
            .execute(
                "INSERT INTO stream_columns (pipeline, scope, columns) VALUES (?1, ?2, ?3)
                 ON CONFLICT (pipeline, scope) DO UPDATE SET columns = excluded.columns",
                params![pipeline, scope, json],
            )
            .map_err(db_err)?;
        Ok(())
    }

    fn dead_letter(&mut self, l: &DeadLetter) -> Result<()> {
        self.conn
            .execute(
                "INSERT INTO dead_letters (run, pipeline, stream, record_key, reason, created_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![l.run, l.pipeline, l.stream, l.key, l.reason, now_rfc3339()],
            )
            .map_err(db_err)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use syncforge_core::ErrorKind;

    #[test]
    fn round_trips_and_history() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("nested/state.db");
        let mut s = SqliteState::open(&path).unwrap();
        let run = s.start_run("p", "full").unwrap();
        let pos = Position(serde_json::json!({"after": [1, "a"]}));
        s.save_checkpoint("p", "t", &pos, run).unwrap();
        assert_eq!(s.checkpoint("p", "t").unwrap(), Some(pos));
        s.finish_run(run, RunStatus::Succeeded, &RunStats::default(), None)
            .unwrap();
        drop(s);
        let mut s = SqliteState::open(&path).unwrap();
        let runs = s.runs(Some("p"), 10).unwrap();
        assert_eq!(runs[0].status, "succeeded");
        s.clear_checkpoint("p", "t").unwrap();
        assert_eq!(s.checkpoint("p", "t").unwrap(), None);
    }

    #[test]
    fn crashed_runs_are_closed_on_the_next_start() {
        let dir = tempfile::tempdir().unwrap();
        let mut s = SqliteState::open(&dir.path().join("s.db")).unwrap();
        let first = s.start_run("p", "full").unwrap();
        let _second = s.start_run("p", "full").unwrap();
        let runs = s.runs(Some("p"), 10).unwrap();
        let r = runs.iter().find(|r| r.id == first).unwrap();
        assert_eq!(r.status, "failed");
        assert!(r.error.as_deref().unwrap().starts_with("abandoned"));
    }

    #[test]
    fn garbage_file_is_refused_not_overwritten() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.db");
        let garbage = b"this is not a database at all, definitely not SQLite format 3 ......".repeat(100);
        std::fs::write(&path, &garbage).unwrap();
        let e = SqliteState::open(&path).err().unwrap();
        assert_eq!(e.kind, ErrorKind::State);
        assert_eq!(
            std::fs::read(&path).unwrap(),
            garbage,
            "the corrupt file must be left untouched"
        );
    }

    #[test]
    fn newer_schema_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.db");
        drop(SqliteState::open(&path).unwrap());
        let c = Connection::open(&path).unwrap();
        c.execute("UPDATE meta SET value = '99' WHERE key = 'schema_version'", [])
            .unwrap();
        drop(c);
        let e = SqliteState::open(&path).err().unwrap();
        assert!(e.message.contains("schema version 99"), "{e}");
    }

    #[test]
    fn corrupt_checkpoint_is_a_state_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.db");
        let mut s = SqliteState::open(&path).unwrap();
        s.conn
            .execute("INSERT INTO checkpoints VALUES ('p', 't', '{not json', 1, 'x')", [])
            .unwrap();
        assert_eq!(s.checkpoint("p", "t").unwrap_err().kind, ErrorKind::State);
    }
}
