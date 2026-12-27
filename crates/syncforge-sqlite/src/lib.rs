//! SQLite destination (docs/connectors/sqlite.md): every batch is one `BEGIN IMMEDIATE` transaction holding its
//! rows and its checkpoint, so it is applied exactly once. SQLite's type affinity can silently change values (a
//! NUMERIC column turns the text '007' into the integer 7 and rounds '1.10' to 1.1), so `prepare` refuses column
//! pairings that are not lossless. A per-pipeline OS file lock keeps a second runner out and is released by the
//! operating system when the process exits, even after a crash.

use rusqlite::types::{Value as SqlValue, ValueRef};
use rusqlite::{Connection, ErrorCode, OptionalExtension, params_from_iter};
use std::collections::HashMap;
use std::fs::File;
use std::path::PathBuf;
use syncforge_core::config::Endpoint;
use syncforge_core::conflict::{self, Track};
use syncforge_core::connector::{ApplyStats, Capabilities, Destination, Position, StreamBinding};
use syncforge_core::model::{Change, Key, LogicalType, Op, Record, Value};
use syncforge_core::{Error, ErrorKind, Result, failpoint, segments};

const BOOKKEEPING: &str = "CREATE TABLE IF NOT EXISTS _syncforge_checkpoints (
    pipeline TEXT NOT NULL,
    scope TEXT NOT NULL,
    position TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    PRIMARY KEY (pipeline, scope)
)";

/// Hashes of the rows SyncForge last wrote, for streams with conflict detection (ADR-009). Created on demand.
const ROW_HASHES: &str = "CREATE TABLE IF NOT EXISTS _syncforge_row_hashes (
    pipeline TEXT NOT NULL,
    scope TEXT NOT NULL,
    key_hash TEXT NOT NULL,
    row_hash TEXT NOT NULL,
    PRIMARY KEY (pipeline, scope, key_hash)
)";

pub struct SqliteDestination {
    path: PathBuf,
    conn: Option<Connection>,
    lock: Option<File>,
    tables: HashMap<String, Table>,
}

#[derive(Debug, Clone)]
struct Table {
    quoted: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Affinity {
    Integer,
    Text,
    Blob,
    Real,
    Numeric,
}

/// SQLite's affinity rules (https://sqlite.org/datatype3.html §3.1), in their documented precedence.
fn affinity(declared: &str) -> Affinity {
    let d = declared.to_ascii_uppercase();
    if d.contains("INT") {
        Affinity::Integer
    } else if d.contains("CHAR") || d.contains("CLOB") || d.contains("TEXT") {
        Affinity::Text
    } else if d.contains("BLOB") || d.is_empty() || d == "ANY" {
        Affinity::Blob
    } else if d.contains("REAL") || d.contains("FLOA") || d.contains("DOUB") {
        Affinity::Real
    } else {
        Affinity::Numeric
    }
}

/// Whether values of `ty` survive storage in a column of `aff` unchanged.
fn lossless(ty: &LogicalType, aff: Affinity) -> bool {
    use Affinity::*;
    match ty {
        LogicalType::Bool | LogicalType::Int => matches!(aff, Integer | Numeric | Blob),
        LogicalType::Float => matches!(aff, Real | Blob),
        LogicalType::Bytes => aff == Blob,
        _ => matches!(aff, Text | Blob),
    }
}

fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

fn sq_error(e: rusqlite::Error, ctx: &str) -> Error {
    let kind = match e.sqlite_error_code() {
        Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked) => ErrorKind::Timeout,
        Some(ErrorCode::ConstraintViolation | ErrorCode::TooBig) => ErrorKind::InvalidRecord,
        Some(ErrorCode::CannotOpen | ErrorCode::PermissionDenied | ErrorCode::ReadOnly) => ErrorKind::Database,
        Some(ErrorCode::DatabaseCorrupt | ErrorCode::NotADatabase) => ErrorKind::State,
        _ => ErrorKind::Database,
    };
    // rusqlite messages name constraints and columns, never bound values.
    Error::new(kind, format!("{ctx}: {e}"))
}

fn to_sql(v: &Value) -> Result<SqlValue> {
    Ok(match v {
        Value::Null => SqlValue::Null,
        Value::Bool(b) => SqlValue::Integer(*b as i64),
        Value::Int(i) => SqlValue::Integer(*i),
        // SQLite stores NaN as NULL: refuse instead of silently changing the value.
        Value::Float(f) if f.is_nan() => return Err(Error::invalid("SQLite cannot store NaN")),
        Value::Float(f) => SqlValue::Real(*f),
        Value::Bytes(b) => SqlValue::Blob(b.clone()),
        other => SqlValue::Text(other.to_text().unwrap_or_default()),
    })
}

fn from_sql(v: ValueRef<'_>) -> Value {
    match v {
        ValueRef::Null => Value::Null,
        ValueRef::Integer(i) => Value::Int(i),
        ValueRef::Real(f) => Value::Float(f),
        ValueRef::Text(t) => Value::Text(String::from_utf8_lossy(t).into_owned()),
        ValueRef::Blob(b) => Value::Bytes(b.to_vec()),
    }
}

/// A destination row (the binding's columns, in order) in the canonical model.
fn decode_row(b: &StreamBinding, r: &rusqlite::Row<'_>, ctx: &str) -> Result<Record> {
    let values = b
        .schema
        .columns
        .iter()
        .enumerate()
        .map(|(i, col)| {
            let v = from_sql(r.get_ref(i).map_err(|e| sq_error(e, ctx))?);
            let v = match (&col.ty, v) {
                (LogicalType::Bytes, Value::Text(s)) => Value::Bytes(s.into_bytes()),
                (_, v) => v,
            };
            v.coerce_to(&col.ty)
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Record { values })
}

/// The bookkeeping for one change of a stream with conflict detection, checked against the row as it is now
/// (ADR-009). The caller holds the write transaction, so nothing changes in between.
fn check_conflict(
    tx: &rusqlite::Transaction<'_>,
    pipeline: &str,
    t: &Table,
    b: &StreamBinding,
    c: &Change,
    ctx: &str,
) -> Result<(String, Track)> {
    let cols: Vec<String> = b.schema.columns.iter().map(|c| quote_ident(&c.name)).collect();
    let cond: Vec<String> = b
        .schema
        .key_names()
        .iter()
        .enumerate()
        .map(|(i, k)| format!("{} = ?{}", quote_ident(k), i + 1))
        .collect();
    let sql = format!(
        "SELECT {} FROM {} WHERE {}",
        cols.join(", "),
        t.quoted,
        cond.join(" AND ")
    );
    let key = b
        .schema
        .key
        .iter()
        .map(|&i| to_sql(&c.record.values[i]))
        .collect::<Result<Vec<_>>>()?;
    let mut st = tx.prepare_cached(&sql).map_err(|e| sq_error(e, ctx))?;
    let mut rows = st.query(params_from_iter(key)).map_err(|e| sq_error(e, ctx))?;
    let current = match rows.next().map_err(|e| sq_error(e, ctx))? {
        Some(r) => Some(decode_row(b, r, ctx)?),
        None => None,
    };
    let kh = c.record.key(&b.schema).hash_hex();
    let stored: Option<String> = tx
        .query_row(
            "SELECT row_hash FROM _syncforge_row_hashes WHERE pipeline = ?1 AND scope = ?2 AND key_hash = ?3",
            [pipeline, b.scope(), &kh],
            |r| r.get(0),
        )
        .optional()
        .map_err(|e| sq_error(e, ctx))?;
    Ok((kh, conflict::check(b, stored.as_deref(), current.as_ref(), c)?))
}

impl SqliteDestination {
    pub fn new(ep: &Endpoint) -> Result<SqliteDestination> {
        let path = ep
            .path
            .clone()
            .ok_or_else(|| Error::config("sqlite endpoint without path"))?;
        Ok(SqliteDestination {
            path,
            conn: None,
            lock: None,
            tables: HashMap::new(),
        })
    }

    fn ctx(&self) -> String {
        format!("destination sqlite {}", self.path.display())
    }

    fn conn(&mut self) -> Result<&mut Connection> {
        if self.conn.is_none() {
            let ctx = self.ctx();
            if !self.path.exists() {
                return Err(Error::schema(format!("{ctx}: the database file does not exist"))
                    .with_hint("create the database and its tables first; SyncForge never creates user tables"));
            }
            let c = Connection::open(&self.path).map_err(|e| sq_error(e, &ctx))?;
            c.busy_timeout(std::time::Duration::from_secs(30))
                .map_err(|e| sq_error(e, &ctx))?;
            c.execute_batch("PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL; PRAGMA foreign_keys = ON;")
                .map_err(|e| sq_error(e, &ctx))?;
            self.conn = Some(c);
        }
        Ok(self.conn.as_mut().unwrap())
    }

    fn lock_path(&self, pipeline: &str) -> PathBuf {
        let mut p = self.path.clone().into_os_string();
        p.push(format!(".syncforge-{pipeline}.lock"));
        PathBuf::from(p)
    }
}

/// (name, declared type, notnull, has default or generated, pk position)
type ColumnRow = (String, String, bool, bool, i64);

fn table_columns(c: &Connection, table: &str, ctx: &str) -> Result<Vec<ColumnRow>> {
    let mut st = c
        .prepare(&format!("PRAGMA table_xinfo({})", quote_ident(table)))
        .map_err(|e| sq_error(e, ctx))?;
    // (name, declared type, notnull, has default or generated, pk position)
    st.query_map([], |r| {
        let hidden: i64 = r.get(6)?;
        Ok((
            r.get::<_, String>(1)?,
            r.get::<_, String>(2)?,
            r.get::<_, i64>(3)? != 0,
            r.get::<_, Option<String>>(4)?.is_some() || hidden != 0,
            r.get::<_, i64>(5)?,
        ))
    })
    .map_err(|e| sq_error(e, ctx))?
    .collect::<rusqlite::Result<Vec<_>>>()
    .map_err(|e| sq_error(e, ctx))
}

fn unique_keys(c: &Connection, table: &str, ctx: &str) -> Result<Vec<Vec<String>>> {
    let mut keys = Vec::new();
    let mut st = c
        .prepare(&format!("PRAGMA index_list({})", quote_ident(table)))
        .map_err(|e| sq_error(e, ctx))?;
    let idx: Vec<(String, bool, bool)> = st
        .query_map([], |r| {
            Ok((r.get(1)?, r.get::<_, i64>(2)? != 0, r.get::<_, i64>(4)? != 0))
        })
        .map_err(|e| sq_error(e, ctx))?
        .collect::<rusqlite::Result<_>>()
        .map_err(|e| sq_error(e, ctx))?;
    for (name, unique, partial) in idx {
        if !unique || partial {
            continue;
        }
        let mut st = c
            .prepare(&format!("PRAGMA index_xinfo({})", quote_ident(&name)))
            .map_err(|e| sq_error(e, ctx))?;
        // (column name, collation, is a key column); auxiliary rowid entries have key = 0.
        let cols: Vec<(Option<String>, Option<String>, bool)> = st
            .query_map([], |r| Ok((r.get(2)?, r.get(4)?, r.get::<_, i64>(5)? != 0)))
            .map_err(|e| sq_error(e, ctx))?
            .collect::<rusqlite::Result<_>>()
            .map_err(|e| sq_error(e, ctx))?;
        let cols: Vec<_> = cols.into_iter().filter(|c| c.2).collect();
        // A non-binary collation (NOCASE, RTRIM) would merge keys the source keeps apart: not a usable key.
        if cols
            .iter()
            .any(|c| !c.1.as_deref().is_some_and(|k| k.eq_ignore_ascii_case("BINARY")))
        {
            continue;
        }
        // Expression indexes have NULL column names.
        if let Some(cols) = cols.into_iter().map(|c| c.0).collect::<Option<Vec<_>>>() {
            keys.push(cols);
        }
    }
    Ok(keys)
}

/// The upsert and delete statements of one stream (positional parameters: every column, or the key columns).
fn statements(t: &Table, b: &StreamBinding) -> (String, String) {
    let cols: Vec<String> = b.schema.columns.iter().map(|c| quote_ident(&c.name)).collect();
    let keys: Vec<String> = b.schema.key_names().iter().map(|k| quote_ident(k)).collect();
    let non_key: Vec<&String> = cols
        .iter()
        .enumerate()
        .filter(|(i, _)| !b.schema.key.contains(i))
        .map(|(_, c)| c)
        .collect();
    let conflict = if non_key.is_empty() {
        "DO NOTHING".to_string()
    } else {
        let set: Vec<String> = non_key.iter().map(|c| format!("{c} = excluded.{c}")).collect();
        // BINARY: a NOCASE or RTRIM column would call a real change "equal" and skip it.
        let cur: Vec<String> = non_key
            .iter()
            .map(|c| format!("{}.{c} COLLATE BINARY", t.quoted))
            .collect();
        let new: Vec<String> = non_key.iter().map(|c| format!("excluded.{c}")).collect();
        format!(
            "DO UPDATE SET {} WHERE ({}) IS NOT ({})",
            set.join(", "),
            cur.join(", "),
            new.join(", ")
        )
    };
    let marks: Vec<String> = (1..=cols.len()).map(|i| format!("?{i}")).collect();
    let upsert = format!(
        "INSERT INTO {} ({}) VALUES ({}) ON CONFLICT ({}) {conflict}",
        t.quoted,
        cols.join(", "),
        marks.join(", "),
        keys.join(", ")
    );
    let delete = format!(
        "DELETE FROM {} WHERE {}",
        t.quoted,
        keys.iter()
            .enumerate()
            .map(|(i, k)| format!("{k} = ?{}", i + 1))
            .collect::<Vec<_>>()
            .join(" AND ")
    );
    (upsert, delete)
}

impl Destination for SqliteDestination {
    fn capabilities(&self) -> Capabilities {
        Capabilities {
            transactional: true,
            idempotent: true,
            exclusive_lock: true,
            conflict_detection: true,
            parallel_apply: false,
            latest_wins: false,
        }
    }

    fn lock(&mut self, pipeline: &str) -> Result<()> {
        let path = self.lock_path(pipeline);
        let f = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&path)
            .map_err(|e| {
                Error::new(
                    ErrorKind::Database,
                    format!("cannot open lock file {}: {e}", path.display()),
                )
            })?;
        match f.try_lock() {
            Ok(()) => {
                self.lock = Some(f);
                Ok(())
            }
            Err(std::fs::TryLockError::WouldBlock) => Err(Error::new(
                ErrorKind::Locked,
                format!("{}: another SyncForge run holds pipeline {pipeline}", self.ctx()),
            )
            .with_hint("wait for it to finish; the lock is released when that process exits")),
            Err(std::fs::TryLockError::Error(e)) => Err(Error::new(
                ErrorKind::Database,
                format!("cannot lock {}: {e}", path.display()),
            )),
        }
    }

    fn prepare(&mut self, _pipeline: &str, bindings: &[StreamBinding]) -> Result<()> {
        let ctx = self.ctx();
        let c = self.conn()?;
        c.execute_batch(BOOKKEEPING).map_err(|e| sq_error(e, &ctx))?;
        if bindings.iter().any(conflict::detects) {
            c.execute_batch(ROW_HASHES).map_err(|e| sq_error(e, &ctx))?;
        }
        let mut tables = HashMap::new();
        for b in bindings {
            let name = &b.config.destination;
            let at = format!("{ctx}: table {name}");
            let cols = table_columns(c, name, &ctx)?;
            if cols.is_empty() {
                return Err(Error::schema(format!("{at} does not exist"))
                    .with_hint("create it first; SyncForge never creates or alters destination tables"));
            }
            for col in &b.schema.columns {
                let Some((_, decl, ..)) = cols.iter().find(|(n, ..)| n == &col.name) else {
                    return Err(Error::schema(format!("{at} has no column {}", col.name)));
                };
                let aff = affinity(decl);
                if !lossless(&col.ty, aff) {
                    return Err(Error::schema(format!(
                        "{at}: column {} is declared '{decl}' ({aff:?} affinity), which would change {} values",
                        col.name,
                        col.ty.name()
                    ))
                    .with_hint(match col.ty {
                        LogicalType::Bool | LogicalType::Int => "declare it INTEGER",
                        LogicalType::Float => "declare it REAL",
                        LogicalType::Bytes => "declare it BLOB",
                        _ => "declare it TEXT (exact text is kept; NUMERIC affinity would convert it)",
                    }));
                }
            }
            let key = b.schema.key_names();
            if let Some(&i) = b
                .schema
                .key
                .iter()
                .find(|&&i| b.schema.columns[i].ty == LogicalType::Decimal)
            {
                return Err(Error::schema(format!(
                    "{at}: key column {} is a decimal, which SQLite can only store as text, ordered differently from numbers",
                    b.schema.columns[i].name
                ))
                .with_hint("use another key, or a PostgreSQL destination"));
            }
            let mut uniques = unique_keys(c, name, &ctx)?;
            // An INTEGER PRIMARY KEY is the rowid and has no index entry; other primary keys appear in index_list.
            let pk: Vec<&ColumnRow> = cols.iter().filter(|c| c.4 > 0).collect();
            if let [only] = pk.as_slice()
                && affinity(&only.1) == Affinity::Integer
            {
                uniques.push(vec![only.0.clone()]);
            }
            if !uniques
                .iter()
                .any(|u| u.len() == key.len() && key.iter().all(|k| u.iter().any(|c| c == k)))
            {
                return Err(Error::schema(format!(
                    "{at} has no primary key or unique index on exactly ({})",
                    key.join(", ")
                )));
            }
            for (n, _, notnull, has_default, _) in &cols {
                if *notnull && !has_default && b.schema.index_of(n).is_none() {
                    return Err(Error::schema(format!(
                        "{at}: column {n} is NOT NULL without a default and is not synchronized"
                    )));
                }
            }
            tables.insert(
                b.scope().to_string(),
                Table {
                    quoted: quote_ident(name),
                },
            );
        }
        self.tables = tables;
        Ok(())
    }

    fn read_checkpoint(&mut self, pipeline: &str, scope: &str) -> Result<Option<Position>> {
        let ctx = self.ctx();
        if !self.path.exists() {
            return Ok(None);
        }
        let c = self.conn()?;
        let exists: bool = c
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = '_syncforge_checkpoints'",
                [],
                |r| r.get::<_, i64>(0),
            )
            .map_err(|e| sq_error(e, &ctx))?
            > 0;
        if !exists {
            return Ok(None);
        }
        let s: Option<String> = c
            .query_row(
                "SELECT position FROM _syncforge_checkpoints WHERE pipeline = ?1 AND scope = ?2",
                [pipeline, scope],
                |r| r.get(0),
            )
            .optional()
            .map_err(|e| sq_error(e, &ctx))?;
        s.map(|s| Position::parse(&s)).transpose()
    }

    fn apply(
        &mut self,
        pipeline: &str,
        scope: &str,
        bindings: &[StreamBinding],
        changes: &[Change],
        checkpoint: &Position,
    ) -> Result<ApplyStats> {
        let ctx = self.ctx();
        let mut stmts = Vec::new();
        for (s, op, seg) in segments(changes, bindings) {
            let b = &bindings[s];
            let t = self
                .tables
                .get(b.scope())
                .ok_or_else(|| Error::internal(format!("stream {} used before prepare", b.scope())))?;
            let (upsert, delete) = statements(t, b);
            stmts.push((b, t.clone(), op, if op == Op::Upsert { upsert } else { delete }, seg));
        }
        let c = self.conn()?;
        let tx = c
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .map_err(|e| sq_error(e, &ctx))?;
        let mut stats = ApplyStats::default();
        for (b, t, op, sql, seg) in stmts {
            let mut st = tx.prepare_cached(&sql).map_err(|e| sq_error(e, &ctx))?;
            for ch in seg {
                let track = conflict::detects(b)
                    .then(|| check_conflict(&tx, pipeline, &t, b, ch, &ctx))
                    .transpose()?;
                match &track {
                    Some((kh, Track::Set(h))) => tx.execute(
                        "INSERT INTO _syncforge_row_hashes (pipeline, scope, key_hash, row_hash) VALUES (?1, ?2, ?3, ?4)
                         ON CONFLICT (pipeline, scope, key_hash) DO UPDATE SET row_hash = excluded.row_hash",
                        [pipeline, b.scope(), kh, h],
                    ),
                    Some((kh, Track::Remove)) => tx.execute(
                        "DELETE FROM _syncforge_row_hashes WHERE pipeline = ?1 AND scope = ?2 AND key_hash = ?3",
                        [pipeline, b.scope(), kh],
                    ),
                    None => Ok(0),
                }
                .map_err(|e| sq_error(e, &ctx))?;
                match op {
                    Op::Upsert => {
                        let vals = ch.record.values.iter().map(to_sql).collect::<Result<Vec<_>>>()?;
                        stats.upserted += st.execute(params_from_iter(vals)).map_err(|e| sq_error(e, &ctx))? as u64;
                    }
                    Op::Delete => {
                        let vals = b
                            .schema
                            .key
                            .iter()
                            .map(|&i| to_sql(&ch.record.values[i]))
                            .collect::<Result<Vec<_>>>()?;
                        stats.deleted += st.execute(params_from_iter(vals)).map_err(|e| sq_error(e, &ctx))? as u64;
                    }
                }
            }
        }
        tx.execute(
            "INSERT INTO _syncforge_checkpoints (pipeline, scope, position, updated_at)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT (pipeline, scope) DO UPDATE SET position = excluded.position, updated_at = excluded.updated_at",
            [pipeline, scope, &checkpoint.to_json_string(), &syncforge_core::log::now_rfc3339()],
        )
        .map_err(|e| sq_error(e, &ctx))?;
        failpoint::hit("before_commit")?;
        tx.commit().map_err(|e| sq_error(e, &ctx))?;
        Ok(stats)
    }

    fn clear_checkpoint(&mut self, pipeline: &str, scope: &str) -> Result<()> {
        if !self.path.exists() {
            return Ok(());
        }
        let had = self.read_checkpoint(pipeline, scope)?.is_some();
        let ctx = self.ctx();
        let c = self.conn()?;
        if had {
            c.execute(
                "DELETE FROM _syncforge_checkpoints WHERE pipeline = ?1 AND scope = ?2",
                [pipeline, scope],
            )
            .map_err(|e| sq_error(e, &ctx))?;
        }
        let tracked: i64 = c
            .query_row(
                "SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = '_syncforge_row_hashes'",
                [],
                |r| r.get(0),
            )
            .map_err(|e| sq_error(e, &ctx))?;
        if tracked > 0 {
            c.execute(
                "DELETE FROM _syncforge_row_hashes WHERE pipeline = ?1 AND scope = ?2",
                [pipeline, scope],
            )
            .map_err(|e| sq_error(e, &ctx))?;
        }
        Ok(())
    }

    fn scan(&mut self, b: &StreamBinding, after: Option<&Key>, limit: usize) -> Result<Vec<Record>> {
        let ctx = self.ctx();
        let t = self
            .tables
            .get(b.scope())
            .cloned()
            .ok_or_else(|| Error::internal(format!("stream {} used before prepare", b.scope())))?;
        let cols: Vec<String> = b.schema.columns.iter().map(|c| quote_ident(&c.name)).collect();
        // BINARY collation: bytewise text order, SyncForge's canonical order, whatever the column declares.
        let keys: Vec<String> = b
            .schema
            .key
            .iter()
            .map(|&i| format!("{} COLLATE BINARY", quote_ident(&b.schema.columns[i].name)))
            .collect();
        let mut params = Vec::new();
        let cond = match after {
            Some(k) => {
                for v in &k.0 {
                    params.push(to_sql(v)?);
                }
                let marks: Vec<String> = (1..=k.0.len()).map(|i| format!("?{i}")).collect();
                format!("WHERE ({}) > ({})", keys.join(", "), marks.join(", "))
            }
            None => String::new(),
        };
        let sql = format!(
            "SELECT {} FROM {} {cond} ORDER BY {} LIMIT {limit}",
            cols.join(", "),
            t.quoted,
            keys.join(", ")
        );
        let c = self.conn()?;
        let mut st = c.prepare_cached(&sql).map_err(|e| sq_error(e, &ctx))?;
        let mut rows = st.query(params_from_iter(params)).map_err(|e| sq_error(e, &ctx))?;
        let mut out = Vec::new();
        while let Some(r) = rows.next().map_err(|e| sq_error(e, &ctx))? {
            out.push(decode_row(b, r, &ctx)?);
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests;
