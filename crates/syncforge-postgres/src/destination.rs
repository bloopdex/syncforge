//! PostgreSQL destination: each batch is one transaction holding its data and its checkpoint (invariant I2), so
//! a batch is applied exactly once. Writes are set-based (`jsonb_populate_recordset`), upserts skip rows that are
//! already identical (`IS DISTINCT FROM`), and a session advisory lock keeps a second runner out (I7).

use crate::catalog::{self, TableInfo, text_expr};
use crate::conn::Conn;
use crate::{collated, connect, pg_error, quote_ident, quote_literal, value_from_text};
use postgres::Client;
use serde_json::Map;
use std::collections::{HashMap, HashSet};
use syncforge_core::config::Endpoint;
use syncforge_core::conflict::{self, Track, Writer};
use syncforge_core::connector::{ApplyStats, Capabilities, Destination, Position, StreamBinding};
use syncforge_core::model::{Change, Column, Key, LogicalType, Op, Record, Value, value_to_json};
use syncforge_core::{Error, ErrorKind, Result, failpoint, segments};

/// Advisory-lock class for pipeline run locks (arbitrary constant; the second key is the pipeline name's hash).
const LOCK_CLASS: i32 = 0x5f5f_5346;

const BOOKKEEPING: &str = "CREATE SCHEMA IF NOT EXISTS syncforge;
    CREATE TABLE IF NOT EXISTS syncforge.checkpoints (
        pipeline text NOT NULL,
        scope text NOT NULL,
        position jsonb NOT NULL,
        updated_at timestamptz NOT NULL DEFAULT now(),
        PRIMARY KEY (pipeline, scope)
    )";

/// Hashes of the rows SyncForge last wrote, for streams with conflict detection (ADR-009). Created on demand.
const ROW_HASHES: &str = "CREATE TABLE IF NOT EXISTS syncforge.row_hashes (
        pipeline text NOT NULL,
        scope text NOT NULL,
        key_hash text NOT NULL,
        row_hash text NOT NULL,
        PRIMARY KEY (pipeline, scope, key_hash)
    )";

pub struct PgDestination {
    ep: Endpoint,
    client: Option<Client>,
    scan_conn: Conn,
    /// Run locks held (the pipeline's, then one per stream), re-taken by a new connection.
    locked: Vec<String>,
    tables: HashMap<String, DestTable>,
    /// With `on_conflict: latest`: the pipeline's replication origin (name, id), created at prepare.
    origin: Option<(String, u32)>,
    /// Writes go under the origin: set by the first apply, then on every new connection. Not at prepare, so that
    /// `doctor` can check a pipeline while it runs (one origin can be in use by only one session).
    origin_live: bool,
}

#[derive(Debug, Clone)]
struct DestTable {
    info: TableInfo,
    /// Destination logical types of the synchronized columns, in binding order.
    types: Vec<LogicalType>,
    /// Native type of each synchronized json/jsonb column (None for other columns).
    json_native: Vec<Option<String>>,
    upsert_sql: String,
    /// Inserts rows that are absent and leaves rows that are present (`on_conflict: latest`).
    insert_sql: String,
    delete_sql: String,
    /// With conflict detection: locks and reads the current rows of a key-only payload.
    current_sql: Option<String>,
    /// With `on_conflict: latest`: the same, plus each row's last writer (replication origin id) and commit time.
    latest_sql: Option<String>,
}

impl PgDestination {
    pub fn new(ep: Endpoint) -> PgDestination {
        PgDestination {
            scan_conn: Conn::new(ep.clone(), true, "destination"),
            ep,
            client: None,
            locked: Vec::new(),
            tables: HashMap::new(),
            origin: None,
            origin_live: false,
        }
    }

    fn ctx(&self) -> String {
        format!("destination {}", self.ep.describe())
    }

    /// Connects on demand. A new connection re-takes the run lock: if another runner took it while we were
    /// disconnected, this runner stops instead of writing concurrently. That refusal is retried as a connection
    /// error, because the server may still hold the lock for our own dropped connection until it notices.
    fn client(&mut self) -> Result<&mut Client> {
        if self.client.as_ref().is_none_or(|c| c.is_closed()) {
            let mut c = connect(&self.ep, false)?;
            for p in &self.locked {
                try_lock(&mut c, p, &self.ctx()).map_err(|mut e| {
                    e.kind = ErrorKind::Connection;
                    e
                })?;
            }
            if let Some((name, _)) = self.origin.as_ref().filter(|_| self.origin_live) {
                c.execute("SELECT pg_replication_origin_session_setup($1)", &[name])
                    .map_err(|e| origin_error(pg_error(e, &self.ctx())))?;
            }
            self.client = Some(c);
        }
        Ok(self.client.as_mut().unwrap())
    }

    fn with_client<T>(&mut self, f: impl FnOnce(&mut Client, &str) -> Result<T>) -> Result<T> {
        let ctx = self.ctx();
        let r = f(self.client()?, &ctx);
        if matches!(&r, Err(e) if e.kind == ErrorKind::Connection) {
            self.client = None;
        }
        r
    }

    /// `on_conflict: latest` (ADR-011): checks commit timestamps are recorded, creates the pipeline's replication
    /// origin if needed and writes under it from now on, so its rows are told apart from local writes (and a
    /// bidirectional source leaves them out of its change log).
    fn setup_origin(&mut self, pipeline: &str) -> Result<()> {
        if self.origin.is_some() {
            return Ok(());
        }
        let origin =
            self.with_client(|c, ctx| {
                let r = c
                .query_one(
                    "SELECT current_setting('server_version_num')::int, current_setting('track_commit_timestamp')::bool,
                            current_database()",
                    &[],
                )
                .map_err(|e| pg_error(e, ctx))?;
                if r.get::<_, i32>(0) < 140000 {
                    return Err(Error::config(format!(
                        "{ctx}: on_conflict: latest needs PostgreSQL 14 or later at the destination"
                    )));
                }
                if !r.get::<_, bool>(1) {
                    return Err(Error::config(format!("{ctx}: track_commit_timestamp is off")).with_hint(
                    "on_conflict: latest compares commit times: set track_commit_timestamp = on and restart the \
                     server (rows committed before that count as oldest)",
                ));
                }
                // Origins are cluster-wide: the database name keeps pipelines of different databases apart.
                let name = format!("syncforge:{}:{pipeline}", r.get::<_, String>(2));
                let id: Option<u32> = c
                    .query_one("SELECT pg_replication_origin_oid($1)", &[&name])
                    .map_err(|e| origin_error(pg_error(e, ctx)))?
                    .get(0);
                let id = match id {
                    Some(id) => id,
                    None => c
                        .query_one("SELECT pg_replication_origin_create($1)", &[&name])
                        .map_err(|e| origin_error(pg_error(e, ctx)))?
                        .get(0),
                };
                Ok((name, id))
            })?;
        self.origin = Some(origin);
        Ok(())
    }

    /// Starts writing under the pipeline's origin, once per run; `client()` repeats it on every new connection.
    fn origin_session(&mut self) -> Result<()> {
        let Some((name, _)) = self.origin.clone().filter(|_| !self.origin_live) else {
            return Ok(());
        };
        self.origin_live = true;
        let fresh = self.client.as_ref().is_none_or(|c| c.is_closed());
        let r = self.with_client(|c, ctx| {
            if !fresh {
                c.execute("SELECT pg_replication_origin_session_setup($1)", &[&name])
                    .map_err(|e| origin_error(pg_error(e, ctx)))?;
            }
            Ok(())
        });
        if r.is_err() {
            // Never keep a connection that might write without the origin.
            self.origin_live = false;
            self.client = None;
        }
        r
    }

    fn table(&self, b: &StreamBinding) -> Result<DestTable> {
        self.tables
            .get(b.scope())
            .cloned()
            .ok_or_else(|| Error::internal(format!("stream {} used before prepare", b.scope())))
    }
}

fn try_lock(c: &mut Client, name: &str, ctx: &str) -> Result<()> {
    let got: bool = c
        .query_one("SELECT pg_try_advisory_lock($1, hashtext($2))", &[&LOCK_CLASS, &name])
        .map_err(|e| pg_error(e, ctx))?
        .get(0);
    if got {
        Ok(())
    } else {
        Err(Error::new(
            ErrorKind::Locked,
            match name.split_once(':') {
                Some((p, stream)) => format!("{ctx}: another SyncForge run is writing stream {stream} of pipeline {p}"),
                None => format!("{ctx}: another SyncForge run holds pipeline {name}"),
            },
        )
        .with_hint("wait for it to finish; the lock is released automatically when that process exits"))
    }
}

fn origin_error(e: Error) -> Error {
    if e.message.contains("42501") {
        e.with_hint(
            "on_conflict: latest writes under a replication origin: GRANT EXECUTE ON FUNCTION \
             pg_replication_origin_oid(text), pg_replication_origin_create(text), \
             pg_replication_origin_session_setup(text) TO the destination role (docs/connectors.md)",
        )
    } else if e.message.contains("55006") {
        // Usually our own previous connection, not yet gone from the server: retried like a lost connection.
        let mut e = e.with_hint(
            "another session is writing under this pipeline's replication origin; is another runner active?",
        );
        e.kind = ErrorKind::Connection;
        e
    } else {
        e
    }
}

/// Why the destination column would silently alter source values, if it would. Narrowing that PostgreSQL
/// rejects (overflow, too-long text) is not listed: those rows fail loudly and are dead-lettered.
fn lossy(src: &Column, dst: &Column) -> Option<&'static str> {
    use LogicalType as T;
    // Type modifiers from the format_type() display: numeric(10,2) -> [10, 2], timestamp(3) ... -> [3].
    let mods = |t: &str| -> Vec<i64> {
        t.split_once('(')
            .and_then(|(_, r)| r.split_once(')'))
            .map(|(m, _)| m.split(',').filter_map(|x| x.trim().parse().ok()).collect())
            .unwrap_or_default()
    };
    let (s, d) = (mods(&src.native_type), mods(&dst.native_type));
    let numeric = |m: &[i64]| match m {
        [p] => Some((*p, 0)),
        [p, s] => Some((*p, *s)),
        _ => None,
    };
    match (&src.ty, &dst.ty) {
        (T::Int, T::Decimal) => None,
        (T::Float, T::Float) => {
            (dst.native_type == "real" && src.native_type != "real").then_some("real rounds double precision values")
        }
        (T::Decimal, T::Decimal) => match (numeric(&s), numeric(&d)) {
            (_, None) => None,
            (None, Some(_)) => Some("a constrained numeric rounds values of an unconstrained one"),
            (Some((sp, ss)), Some((dp, ds))) => (ds < ss || dp - ds < sp - ss)
                .then_some("the destination numeric has a smaller scale or fewer integer digits"),
        },
        (T::Time, T::Time) | (T::Timestamp, T::Timestamp) | (T::TimestampTz, T::TimestampTz) => {
            (d.first().unwrap_or(&6) < s.first().unwrap_or(&6))
                .then_some("the destination rounds fractional seconds to fewer digits")
        }
        (T::Text, T::Text) => (dst.native_type.starts_with("character(") && src.native_type != dst.native_type)
            .then_some("character(n) pads values with spaces"),
        (a, b) if a != b => Some("the types differ"),
        _ => None,
    }
}

/// The upsert, insert-if-absent and delete statements of one stream, each taking one JSON array parameter (built
/// at prepare).
fn statements(t: &TableInfo, json_native: &[Option<String>], b: &StreamBinding) -> (String, String, String) {
    let tbl = &t.qualified;
    let cols: Vec<String> = b.schema.columns.iter().map(|c| quote_ident(&c.name)).collect();
    let key_cols: Vec<String> = b.schema.key_names().iter().map(|k| quote_ident(k)).collect();
    let non_key: Vec<&String> = cols
        .iter()
        .enumerate()
        .filter(|(i, _)| !b.schema.key.contains(i))
        .map(|(_, c)| c)
        .collect();
    let select: Vec<String> = b
        .schema
        .columns
        .iter()
        .zip(json_native)
        .map(|(c, j)| match j {
            Some(native) => format!("(e->>{})::{native}", quote_literal(&c.name)),
            None => format!("r.{}", quote_ident(&c.name)),
        })
        .collect();
    let insert = |conflict: &str| {
        format!(
            "INSERT INTO {tbl} ({c}) SELECT {sel} FROM jsonb_array_elements($1::text::jsonb) e, \
             LATERAL jsonb_populate_record(NULL::{tbl}, e) r ON CONFLICT ({k}) {conflict}",
            c = cols.join(", "),
            sel = select.join(", "),
            k = key_cols.join(", ")
        )
    };
    let upsert_sql = {
        let conflict = if non_key.is_empty() {
            "DO NOTHING".to_string()
        } else {
            let set: Vec<String> = non_key.iter().map(|c| format!("{c} = EXCLUDED.{c}")).collect();
            // Compare exact text forms under a binary collation: `json` has no equality operator, and citext or
            // case-insensitive collations would call a real change "equal" and skip it.
            let cur: Vec<String> = non_key
                .iter()
                .map(|c| format!("({tbl}.{c})::text COLLATE \"C\""))
                .collect();
            let new: Vec<String> = non_key
                .iter()
                .map(|c| format!("(EXCLUDED.{c})::text COLLATE \"C\""))
                .collect();
            format!(
                "DO UPDATE SET {} WHERE ({}) IS DISTINCT FROM ({})",
                set.join(", "),
                cur.join(", "),
                new.join(", ")
            )
        };
        insert(&conflict)
    };
    let delete_sql = {
        let on: Vec<String> = key_cols.iter().map(|k| format!("t.{k} = r.{k}")).collect();
        format!(
            "DELETE FROM {tbl} t USING jsonb_populate_recordset(NULL::{tbl}, $1::text::jsonb) r WHERE {}",
            on.join(" AND ")
        )
    };
    (upsert_sql, insert("DO NOTHING"), delete_sql)
}

/// One JSON array element per change. json/jsonb destination columns carry the value's JSON *text* (read back with
/// `(e->>col)::jsonb`), because `jsonb_populate_record` would turn a JSON `null` into SQL NULL, and so that json
/// keeps its exact text.
fn payload(b: &StreamBinding, json_cols: &[Option<String>], changes: &[Change], key_only: bool) -> String {
    let rows: Vec<serde_json::Value> = changes
        .iter()
        .map(|c| {
            let mut m = Map::new();
            for (i, col) in b.schema.columns.iter().enumerate() {
                if !key_only || b.schema.key.contains(&i) {
                    let v = &c.record.values[i];
                    let j = match (&json_cols[i], v) {
                        (Some(_), Value::Null) => serde_json::Value::Null,
                        (Some(_), Value::Json(j)) => serde_json::Value::String(j.to_string()),
                        (Some(_), other) => serde_json::Value::String(other.to_text().unwrap_or_default()),
                        (None, other) => value_to_json(other),
                    };
                    m.insert(col.name.clone(), j);
                }
            }
            serde_json::Value::Object(m)
        })
        .collect();
    serde_json::Value::Array(rows).to_string()
}

/// Locks and reads the current rows of a segment's keys and their stored hashes, and checks every change against
/// them (ADR-009). Returns the bookkeeping to write after the segment: (keys, hashes) to set, keys to remove.
#[allow(clippy::too_many_arguments)]
fn check_conflicts(
    tx: &mut postgres::Transaction<'_>,
    pipeline: &str,
    b: &StreamBinding,
    seg: &[Change],
    current_sql: &str,
    keys: &str,
    types: &[LogicalType],
    ctx: &str,
) -> Result<(Vec<String>, Vec<String>, Vec<String>)> {
    let mut current = HashMap::new();
    for row in tx.query(current_sql, &[&keys]).map_err(|e| pg_error(e, ctx))? {
        let values = types
            .iter()
            .zip(&b.schema.columns)
            .enumerate()
            .map(|(i, (dty, col))| value_from_text(row.get::<_, Option<String>>(i), dty)?.coerce_to(&col.ty))
            .collect::<Result<Vec<_>>>()?;
        let r = Record { values };
        current.insert(r.key(&b.schema).hash_hex(), r);
    }
    let key_hashes: Vec<String> = seg.iter().map(|c| c.record.key(&b.schema).hash_hex()).collect();
    let stored: HashMap<String, String> = tx
        .query(
            "SELECT key_hash, row_hash FROM syncforge.row_hashes WHERE pipeline = $1 AND scope = $2 AND key_hash = ANY($3)",
            &[&pipeline, &b.scope(), &key_hashes],
        )
        .map_err(|e| pg_error(e, ctx))?
        .into_iter()
        .map(|r| (r.get(0), r.get(1)))
        .collect();
    let (mut set_keys, mut set_hashes, mut removed) = (Vec::new(), Vec::new(), Vec::new());
    for (c, k) in seg.iter().zip(key_hashes) {
        match conflict::check(b, stored.get(&k).map(String::as_str), current.get(&k), c)? {
            Track::Set(h) => {
                set_keys.push(k);
                set_hashes.push(h);
            }
            Track::Remove => removed.push(k),
        }
    }
    Ok((set_keys, set_hashes, removed))
}

/// `on_conflict: latest`: locks and reads the current rows of a segment's keys with their last writer and commit
/// time, and returns the changes `conflict::latest_applies` lets through (ADR-011): those for rows present, then
/// those for rows absent at the time of the read. Rows written earlier in this
/// transaction (`written`) or under the pipeline's origin count as this pipeline's own.
#[allow(clippy::too_many_arguments)]
fn resolve_latest(
    tx: &mut postgres::Transaction<'_>,
    b: &StreamBinding,
    seg: &[Change],
    latest_sql: &str,
    keys: &str,
    types: &[LogicalType],
    origin: Option<u32>,
    written: &HashSet<(usize, String)>,
    ctx: &str,
) -> Result<(Vec<Change>, Vec<Change>, u64)> {
    let n = types.len();
    let mut current = HashMap::new();
    for row in tx.query(latest_sql, &[&keys]).map_err(|e| pg_error(e, ctx))? {
        let values = types
            .iter()
            .zip(&b.schema.columns)
            .enumerate()
            .map(|(i, (dty, col))| value_from_text(row.get::<_, Option<String>>(i), dty)?.coerce_to(&col.ty))
            .collect::<Result<Vec<_>>>()?;
        let r = Record { values };
        let k = r.key(&b.schema).hash_hex();
        let roident: Option<u32> = row.get(n);
        let writer = if roident.is_some() && roident == origin || written.contains(&(b.index, k.clone())) {
            Writer::Us
        } else {
            Writer::Other(row.get(n + 1))
        };
        current.insert(k, (r, writer));
    }
    let (mut present, mut absent, mut superseded) = (Vec::new(), Vec::new(), 0);
    for c in seg {
        let cur = current.get(&c.record.key(&b.schema).hash_hex());
        if conflict::latest_applies(cur.map(|(r, w)| (r, *w)), c) {
            if cur.is_some() { &mut present } else { &mut absent }.push(c.clone());
        } else if cur.is_none_or(|(r, _)| *r != c.record) {
            // Left out and different from the row: a write that lost (not a snapshot row already in place).
            superseded += 1;
        }
    }
    Ok((present, absent, superseded))
}

impl Destination for PgDestination {
    fn capabilities(&self) -> Capabilities {
        let mut c = Capabilities::default();
        c.transactional = true;
        c.idempotent = true;
        c.exclusive_lock = true;
        c.conflict_detection = true;
        c.parallel_apply = true;
        c.latest_wins = true;
        c
    }

    fn lock(&mut self, pipeline: &str) -> Result<()> {
        let ctx = self.ctx();
        let c = self.client()?;
        try_lock(c, pipeline, &ctx)?;
        if !self.locked.iter().any(|l| l == pipeline) {
            self.locked.push(pipeline.to_string());
        }
        Ok(())
    }

    fn unlock(&mut self, name: &str) -> Result<()> {
        self.locked.retain(|l| l != name);
        // A lost connection has released it already; the next connection does not re-take it.
        if self.client.as_ref().is_none_or(|c| c.is_closed()) {
            return Ok(());
        }
        self.with_client(|c, ctx| {
            c.execute(
                "SELECT pg_advisory_unlock(    fn lock(&mut self, pipeline: &str) -> Result<()> {
        let ctx = self.ctx();
        let c = self.client()?;
        try_lock(c, pipeline, &ctx)?;
        if !self.locked.iter().any(|l| l == pipeline) {
            self.locked.push(pipeline.to_string());
        }
        Ok(())
    }
, hashtext())",
                &[&LOCK_CLASS, &name],
            )
            .map(drop)
            .map_err(|e| pg_error(e, ctx))
        })
    }

    fn prepare(&mut self, pipeline: &str, bindings: &[StreamBinding]) -> Result<()> {
        // CREATE … IF NOT EXISTS still demands CREATE privilege, so a pre-created table must not be "created" again.
        self.with_client(|c, ctx| {
            let exists: bool = c
                .query_one("SELECT to_regclass('syncforge.checkpoints') IS NOT NULL", &[])
                .map_err(|e| pg_error(e, ctx))?
                .get(0);
            if exists {
                return Ok(());
            }
            c.batch_execute(BOOKKEEPING).map_err(|e| {
                let e = pg_error(e, ctx);
                match e.kind {
                    ErrorKind::Auth => e.with_hint(
                        "this role cannot create the bookkeeping table syncforge.checkpoints; grant CREATE on the \
                         database once, or have an administrator create it (docs/connectors.md)",
                    ),
                    _ => e,
                }
            })
        })?;
        let mut seen = std::collections::HashMap::new();
        for b in bindings {
            let info = self.with_client(|c, ctx| catalog::describe(c, &b.config.destination, ctx))?;
            if let Some(other) = seen.insert(info.qualified.clone(), b.config.destination.clone()) {
                return Err(Error::config(format!(
                    "streams {other} and {} both write destination table {}",
                    b.config.destination, info.qualified
                )));
            }
            let at = format!("destination table {}", info.qualified);
            let mut types = Vec::new();
            let mut json_native = Vec::new();
            for col in &b.schema.columns {
                let d = info.column(&col.name).ok_or_else(|| {
                    Error::schema(format!("{at} has no column {}", col.name))
                        .with_hint("SyncForge never alters destination tables; add the column, or limit `columns`")
                })?;
                if d.generated {
                    return Err(Error::schema(format!("{at}: column {} is generated", col.name)));
                }
                if let Some(why) = lossy(col, &d.column) {
                    return Err(Error::schema(format!(
                        "{at}: column {} is {} but the source's is {}: {why}",
                        col.name, d.column.native_type, col.native_type
                    ))
                    .with_hint("give the destination column the source's type, or a wider one (docs/connectors.md)"));
                }
                let json_like = d.column.ty == LogicalType::Json || d.column.native_type == "json";
                json_native.push(json_like.then(|| d.column.native_type.clone()));
                types.push(d.column.ty.clone());
            }
            let key = b.schema.key_names();
            if !info
                .unique_keys
                .iter()
                .any(|u| u.len() == key.len() && key.iter().all(|k| u.iter().any(|c| c == k)))
            {
                return Err(Error::schema(format!(
                    "{at} has no primary key or unique index on exactly ({})",
                    key.join(", ")
                ))
                .with_hint("SyncForge upserts by key; create a unique index on the key columns"));
            }
            for c in &info.columns {
                let synced = b.schema.index_of(&c.column.name).is_some();
                if !synced && !c.column.nullable && !c.has_default && !c.generated {
                    return Err(Error::schema(format!(
                        "{at}: column {} is NOT NULL without a default and is not synchronized",
                        c.column.name
                    )));
                }
            }
            let (upsert_sql, insert_sql, delete_sql) = statements(&info, &json_native, b);
            let read_sql = |extra: &str, join: &str| {
                let tbl = &info.qualified;
                let cols: Vec<String> = b.schema.columns.iter().map(|c| text_expr("t", &c.name)).collect();
                let on: Vec<String> = b
                    .schema
                    .key_names()
                    .iter()
                    .map(|k| format!("t.{k} = r.{k}", k = quote_ident(k)))
                    .collect();
                format!(
                    "SELECT {}{extra} FROM {tbl} t JOIN jsonb_populate_recordset(NULL::{tbl}, $1::text::jsonb) r ON {}{join} \
                     FOR UPDATE OF t",
                    cols.join(", "),
                    on.join(" AND ")
                )
            };
            let current_sql = conflict::detects(b).then(|| read_sql("", ""));
            // The row's last writer: its replication origin (0: a local session) and commit time in µs since 1970.
            let latest_sql = conflict::latest(b).then(|| {
                read_sql(
                    ", x.roident, (extract(epoch FROM x.timestamp) * 1000000)::bigint",
                    " CROSS JOIN LATERAL pg_xact_commit_timestamp_origin(t.xmin) x",
                )
            });
            self.tables.insert(
                b.scope().to_string(),
                DestTable {
                    info,
                    types,
                    json_native,
                    upsert_sql,
                    insert_sql,
                    delete_sql,
                    current_sql,
                    latest_sql,
                },
            );
        }
        if bindings.iter().any(conflict::latest) {
            self.setup_origin(pipeline)?;
        }
        if bindings.iter().any(conflict::detects) {
            self.with_client(|c, ctx| {
                let exists: bool = c
                    .query_one("SELECT to_regclass('syncforge.row_hashes') IS NOT NULL", &[])
                    .map_err(|e| pg_error(e, ctx))?
                    .get(0);
                if exists {
                    return Ok(());
                }
                c.batch_execute(ROW_HASHES).map_err(|e| {
                    let e = pg_error(e, ctx);
                    match e.kind {
                        ErrorKind::Auth => e.with_hint(
                            "conflict detection needs the bookkeeping table syncforge.row_hashes; grant CREATE on \
                             schema syncforge once, or have an administrator create it (docs/connectors.md)",
                        ),
                        _ => e,
                    }
                })
            })?;
        }
        Ok(())
    }

    fn read_checkpoint(&mut self, pipeline: &str, scope: &str) -> Result<Option<Position>> {
        let row = self.with_client(|c, ctx| {
            c.query_opt(
                "SELECT position::text FROM syncforge.checkpoints WHERE pipeline = $1 AND scope = $2",
                &[&pipeline, &scope],
            )
            .map_err(|e| pg_error(e, ctx))
        });
        match row {
            Ok(r) => r.map(|r| Position::parse(r.get::<_, &str>(0))).transpose(),
            // Before the first prepare the bookkeeping table does not exist: no checkpoint.
            Err(e) if e.message.contains("42P01") || e.message.contains("3F000") => Ok(None),
            Err(e) => Err(e),
        }
    }

    fn apply(
        &mut self,
        pipeline: &str,
        scope: &str,
        bindings: &[StreamBinding],
        changes: &[Change],
        checkpoint: &Position,
    ) -> Result<ApplyStats> {
        self.origin_session()?;
        // Statements and payloads are built before the transaction opens.
        let mut stmts = Vec::new();
        for (s, op, seg) in segments(changes, bindings) {
            let b = &bindings[s];
            let t = self
                .tables
                .get(b.scope())
                .ok_or_else(|| Error::internal(format!("stream {} used before prepare", b.scope())))?;
            let (sql, key_only) = match op {
                Op::Upsert => (t.upsert_sql.clone(), false),
                Op::Delete => (t.delete_sql.clone(), true),
            };
            let detect = t
                .current_sql
                .clone()
                .map(|q| (q, payload(b, &t.json_native, seg, true), t.types.clone()));
            let latest = t.latest_sql.clone().map(|q| {
                (
                    q,
                    payload(b, &t.json_native, seg, true),
                    t.types.clone(),
                    t.json_native.clone(),
                    t.insert_sql.clone(),
                )
            });
            stmts.push((
                b,
                seg,
                op,
                sql,
                payload(b, &t.json_native, seg, key_only),
                detect,
                latest,
            ));
        }
        let pos = checkpoint.to_json_string();
        let origin = self.origin.as_ref().map(|o| o.1);
        self.with_client(|c, ctx| {
            let mut tx = c.transaction().map_err(|e| pg_error(e, ctx))?;
            let mut stats = ApplyStats::default();
            let mut written = HashSet::new();
            for (b, seg, op, sql, data, detect, latest) in &stmts {
                if let Some((latest_sql, keys, types, json_native, insert_sql)) = latest {
                    let (present, absent, superseded) =
                        resolve_latest(&mut tx, b, seg, latest_sql, keys, types, origin, &written, ctx)?;
                    failpoint::hit("latest_resolved")?;
                    stats.superseded += superseded;
                    let mut run = |sql: &str, kept: &[Change]| -> Result<u64> {
                        if kept.is_empty() {
                            return Ok(0);
                        }
                        let data = payload(b, json_native, kept, *op == Op::Delete);
                        tx.execute(sql, &[&data]).map_err(|e| pg_error(e, ctx))
                    };
                    if *op == Op::Delete {
                        stats.deleted += run(sql, &[present, absent].concat())?;
                        continue;
                    }
                    let key = |c: &Change| (b.index, c.record.key(&b.schema).hash_hex());
                    stats.upserted += run(sql, &present)?;
                    written.extend(present.iter().map(key));
                    // A row absent when read was not locked: a local session may have inserted it since, later than
                    // the source's commit, so it is kept and the change counts as superseded.
                    let inserted = run(insert_sql, &absent)?;
                    stats.upserted += inserted;
                    stats.superseded += absent.len() as u64 - inserted;
                    if inserted == absent.len() as u64 {
                        written.extend(absent.iter().map(key));
                    }
                    continue;
                }
                let tracks = match detect {
                    Some((current_sql, keys, types)) => Some(check_conflicts(
                        &mut tx,
                        pipeline,
                        b,
                        seg,
                        current_sql,
                        keys,
                        types,
                        ctx,
                    )?),
                    None => None,
                };
                let n = tx.execute(sql.as_str(), &[data]).map_err(|e| pg_error(e, ctx))?;
                match op {
                    Op::Upsert => stats.upserted += n,
                    Op::Delete => stats.deleted += n,
                }
                if let Some((set_keys, set_hashes, removed)) = tracks {
                    tx.execute(
                        "INSERT INTO syncforge.row_hashes (pipeline, scope, key_hash, row_hash)
                         SELECT $1, $2, k, h FROM unnest($3::text[], $4::text[]) AS u(k, h)
                         ON CONFLICT (pipeline, scope, key_hash) DO UPDATE SET row_hash = EXCLUDED.row_hash
                         WHERE row_hashes.row_hash <> EXCLUDED.row_hash",
                        &[&pipeline, &b.scope(), &set_keys, &set_hashes],
                    )
                    .map_err(|e| pg_error(e, ctx))?;
                    tx.execute(
                        "DELETE FROM syncforge.row_hashes WHERE pipeline = $1 AND scope = $2 AND key_hash = ANY($3)",
                        &[&pipeline, &b.scope(), &removed],
                    )
                    .map_err(|e| pg_error(e, ctx))?;
                }
            }
            tx.execute(
                "INSERT INTO syncforge.checkpoints (pipeline, scope, position) VALUES ($1, $2, $3::text::jsonb)
                 ON CONFLICT (pipeline, scope) DO UPDATE SET position = EXCLUDED.position, updated_at = now()",
                &[&pipeline, &scope, &pos],
            )
            .map_err(|e| pg_error(e, ctx))?;
            failpoint::hit("before_commit")?;
            tx.commit().map_err(|e| pg_error(e, ctx))?;
            Ok(stats)
        })
    }

    fn clear_checkpoint(&mut self, pipeline: &str, scope: &str) -> Result<()> {
        for sql in [
            "DELETE FROM syncforge.checkpoints WHERE pipeline = $1 AND scope = $2",
            "DELETE FROM syncforge.row_hashes WHERE pipeline = $1 AND scope = $2",
        ] {
            let r = self.with_client(|c, ctx| c.execute(sql, &[&pipeline, &scope]).map_err(|e| pg_error(e, ctx)));
            match r {
                // Tables not created yet: nothing to clear.
                Err(e) if e.message.contains("42P01") || e.message.contains("3F000") => {}
                other => {
                    other?;
                }
            }
        }
        Ok(())
    }

    fn scan(&mut self, b: &StreamBinding, after: Option<&Key>, limit: usize) -> Result<Vec<Record>> {
        let t = self.table(b)?;
        let key_expr = |a: &str| -> String {
            b.schema
                .key
                .iter()
                .map(|&i| {
                    collated(
                        &format!("{a}.{}", quote_ident(&b.schema.columns[i].name)),
                        &b.schema.columns[i].ty,
                    )
                })
                .collect::<Vec<_>>()
                .join(", ")
        };
        let select: Vec<String> = b.schema.columns.iter().map(|c| text_expr("t", &c.name)).collect();
        let mut sql = format!("SELECT {} FROM {} t", select.join(", "), t.info.qualified);
        if let Some(k) = after {
            let mut obj = Map::new();
            for (v, &i) in k.0.iter().zip(&b.schema.key) {
                obj.insert(b.schema.columns[i].name.clone(), value_to_json(v));
            }
            sql.push_str(&format!(
                " WHERE ({}) > (SELECT {} FROM jsonb_populate_record(NULL::{}, {}::jsonb) r)",
                key_expr("t"),
                key_expr("r"),
                t.info.qualified,
                quote_literal(&serde_json::Value::Object(obj).to_string())
            ));
        }
        sql.push_str(&format!(" ORDER BY {}", key_expr("t")));
        let from = after.map(|k| k.to_json()).unwrap_or_default().to_string();
        // A separate read-only session: a portal's transaction cannot share a session with apply transactions.
        let rows = self
            .scan_conn
            .fetch(&format!("scan:{}", b.scope()), &from, &sql, limit)?;
        let records = rows
            .into_iter()
            .map(|r| {
                let values = t
                    .types
                    .iter()
                    .zip(&b.schema.columns)
                    .zip(r)
                    .map(|((dty, col), v)| value_from_text(v, dty)?.coerce_to(&col.ty))
                    .collect::<Result<Vec<_>>>()?;
                Ok(Record { values })
            })
            .collect::<Result<Vec<_>>>()?;
        if let Some(last) = records.last() {
            self.scan_conn.stopped_at(last.key(&b.schema).to_json().to_string());
        }
        Ok(records)
    }
}
