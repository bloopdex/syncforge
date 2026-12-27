//! PostgreSQL source: catalog-driven discovery, keyset snapshot pages, `(cursor, key)` incremental pages with a
//! rewind window, ordered scans. Source sessions are read-only.

use crate::catalog::{self, TableInfo, is_temporal_or_int, text_expr};
use crate::conn::{Conn, TextRow};
use crate::{collated, orderable_key, pg_error, quote_ident, quote_literal, value_from_text};
use serde_json::{Map, json};
use std::collections::HashMap;
use syncforge_core::config::{CdcConfig, Endpoint, Mode, StreamConfig};
use syncforge_core::connector::{Finding, Position, ReadBatch, Source, StreamBinding};
use syncforge_core::engine::{key_from_position, malformed_checkpoint};
use syncforge_core::model::{Change, Column, Key, LogicalType, Record, Schema, value_from_json, value_to_json};
use syncforge_core::{Error, ErrorKind, Result};

pub struct PgSource {
    pub(crate) conn: Conn,
    tables: HashMap<String, SourceTable>,
}

#[derive(Debug, Clone)]
pub(crate) struct SourceTable {
    pub(crate) info: TableInfo,
    cursor: Option<Column>,
    /// SQL predicate over alias `t` that is true for soft-deleted rows.
    soft_delete: Option<String>,
    rewind_secs: u64,
}

impl PgSource {
    pub fn new(ep: Endpoint) -> PgSource {
        PgSource {
            conn: Conn::new(ep, true, "source"),
            tables: HashMap::new(),
        }
    }

    pub(crate) fn table(&self, b: &StreamBinding) -> Result<SourceTable> {
        self.tables
            .get(b.scope())
            .cloned()
            .ok_or_else(|| Error::internal(format!("stream {} read before discovery", b.scope())))
    }

    fn select_list(b: &StreamBinding, t: &SourceTable) -> String {
        let mut cols: Vec<String> = b.schema.columns.iter().map(|c| text_expr("t", &c.name)).collect();
        if let Some(c) = &t.cursor {
            cols.push(text_expr("t", &c.name));
        }
        if let Some(predicate) = &t.soft_delete {
            cols.push(predicate.clone());
        }
        cols.join(", ")
    }

    fn key_exprs(b: &StreamBinding, alias: &str) -> Vec<String> {
        b.schema
            .key
            .iter()
            .map(|&i| {
                let c = &b.schema.columns[i];
                collated(&format!("{alias}.{}", quote_ident(&c.name)), &c.ty)
            })
            .collect()
    }

    fn key_object(b: &StreamBinding, key: &Key, into: &mut Map<String, serde_json::Value>) {
        for (v, &i) in key.0.iter().zip(&b.schema.key) {
            into.insert(b.schema.columns[i].name.clone(), value_to_json(v));
        }
    }

    fn records(b: &StreamBinding, rows: &[TextRow]) -> Result<Vec<Record>> {
        rows.iter()
            .map(|r| {
                let values = b
                    .schema
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(i, c)| value_from_text(r[i].clone(), &c.ty))
                    .collect::<Result<Vec<_>>>()?;
                Ok(Record { values })
            })
            .collect()
    }

    /// Rows with key > `after`, in canonical key order; soft-deleted rows only when `with_deleted`.
    fn key_page(
        &mut self,
        ident: &str,
        b: &StreamBinding,
        after: Option<&Key>,
        limit: usize,
        with_deleted: bool,
    ) -> Result<Vec<TextRow>> {
        let t = self.table(b)?;
        let keys = Self::key_exprs(b, "t").join(", ");
        let mut sql = format!(
            "SELECT {} FROM {} t WHERE true",
            Self::select_list(b, &t),
            t.info.qualified
        );
        if let (false, Some(predicate)) = (with_deleted, &t.soft_delete) {
            sql.push_str(&format!(" AND NOT ({predicate})"));
        }
        if let Some(k) = after {
            let mut obj = Map::new();
            Self::key_object(b, k, &mut obj);
            sql.push_str(&format!(
                " AND ({keys}) > (SELECT {} FROM jsonb_populate_record(NULL::{}, {}::jsonb) r)",
                Self::key_exprs(b, "r").join(", "),
                t.info.qualified,
                quote_literal(&serde_json::Value::Object(obj).to_string())
            ));
        }
        sql.push_str(&format!(" ORDER BY {keys}"));
        let from = after.map(|k| k.to_json()).unwrap_or_default().to_string();
        self.conn.fetch(&format!("{ident}:{}", b.scope()), &from, &sql, limit)
    }
}

impl Source for PgSource {
    fn discover(&mut self, sc: &StreamConfig, mode: Mode) -> Result<Schema> {
        let info = self.conn.with(|c, ctx| catalog::describe(c, &sc.source, ctx))?;
        let at = format!("stream {}", sc.source);
        let wanted: Vec<String> = match &sc.columns {
            Some(cols) => cols.clone(),
            None => info.columns.iter().map(|c| c.column.name.clone()).collect(),
        };
        let mut columns = Vec::new();
        for name in &wanted {
            let c = info
                .column(name)
                .ok_or_else(|| Error::schema(format!("{at}: column {name} does not exist in {}", info.qualified)))?;
            columns.push(c.column.clone());
        }
        let key_names = match &sc.key {
            Some(k) => k.clone(),
            None if !info.primary_key.is_empty() => info.primary_key.clone(),
            None => {
                return Err(Error::schema(format!("{at}: {} has no primary key", info.qualified))
                    .with_hint("set key: [column, ...] to columns that uniquely identify a row"));
            }
        };
        let mut key = Vec::new();
        for k in &key_names {
            let i = columns
                .iter()
                .position(|c| &c.name == k)
                .ok_or_else(|| Error::schema(format!("{at}: key column {k} is not synchronized")))?;
            if columns[i].nullable {
                return Err(Error::schema(format!("{at}: key column {k} is nullable"))
                    .with_hint("rows with a NULL key cannot be identified; use NOT NULL columns as the key"));
            }
            if !orderable_key(&columns[i].ty) {
                return Err(Error::schema(format!(
                    "{at}: key column {k} has type {}, which has no canonical order",
                    columns[i].native_type
                )));
            }
            key.push(i);
        }
        if sc.key.is_some() && !info.unique_keys.iter().any(|u| u.iter().all(|c| key_names.contains(c))) {
            return Err(Error::schema(format!(
                "{at}: no unique index guarantees ({}) identifies one row",
                key_names.join(", ")
            ))
            .with_hint("add a unique constraint on the key columns at the source"));
        }
        if mode == Mode::Cdc {
            // Deletes and key changes carry only the replica identity: it must determine the stream's key.
            let same = |a: &[String]| a.len() == key_names.len() && a.iter().all(|c| key_names.contains(c));
            let ok = match info.replica_identity {
                'f' => true,
                'd' | 'i' => same(&info.identity_key),
                _ => false,
            };
            if !ok {
                return Err(Error::schema(format!(
                    "{at}: the replica identity of {} does not carry the key ({}), so deletes could not be applied",
                    info.qualified,
                    key_names.join(", ")
                ))
                .with_hint(format!(
                    "use the primary key as the stream key, or ALTER TABLE {} REPLICA IDENTITY FULL",
                    info.qualified
                )));
            }
        }
        let mut cursor = None;
        let mut rewind_secs = 0;
        if mode == Mode::Incremental {
            let name = sc.cursor.as_deref().unwrap_or_default();
            let c = info
                .column(name)
                .ok_or_else(|| Error::schema(format!("{at}: cursor column {name} does not exist")))?
                .column
                .clone();
            if !is_temporal_or_int(&c.ty) {
                return Err(Error::schema(format!(
                    "{at}: cursor column {name} has type {}; use a timestamp, date or integer column",
                    c.native_type
                )));
            }
            let temporal = c.ty != LogicalType::Int;
            rewind_secs = match sc.lookback {
                Some(d) if !temporal && !d.is_zero() => {
                    return Err(Error::config(format!(
                        "{at}: lookback_secs applies to timestamp cursors; {name} is an integer"
                    )));
                }
                Some(d) => d.as_secs(),
                None if temporal => 300,
                None => 0,
            };
            cursor = Some(c);
        }
        // The predicate that marks a row deleted: a boolean flag when true, any other column when set.
        let soft_delete = match &sc.soft_delete_column {
            None => None,
            Some(sd) => match info.column(sd) {
                None => return Err(Error::schema(format!("{at}: soft_delete_column {sd} does not exist"))),
                Some(c) if c.column.ty == LogicalType::Bool => Some(format!("(t.{} IS TRUE)", quote_ident(sd))),
                Some(_) => Some(format!("(t.{} IS NOT NULL)", quote_ident(sd))),
            },
        };
        let schema = Schema { columns, key };
        self.tables.insert(
            sc.destination.clone(),
            SourceTable {
                info,
                cursor,
                soft_delete,
                rewind_secs,
            },
        );
        Ok(schema)
    }

    fn resume_position(&mut self, b: &StreamBinding, mode: Mode, stored: Option<&Position>) -> Result<Position> {
        let Some(stored) = stored else {
            return Ok(Position::start());
        };
        if mode == Mode::Incremental
            && let Some(c) = stored.get("cursor")
        {
            let t = self.table(b)?;
            key_from_position(b, stored.get("key"))?;
            if let Some(col) = &t.cursor {
                // Parse the stored cursor exactly as `read` will, so a bad one is a checkpoint error, not a record error.
                let probe = format!(
                    "SELECT (jsonb_populate_record(NULL::{}, {}::jsonb)).{}",
                    t.info.qualified,
                    quote_literal(&json!({ col.name.clone(): c }).to_string()),
                    quote_ident(&col.name)
                );
                self.conn.close_portal();
                self.conn
                    .with(|cl, ctx| cl.simple_query(&probe).map(drop).map_err(|e| pg_error(e, ctx)))
                    .map_err(|e| match e.kind {
                        ErrorKind::InvalidRecord => malformed_checkpoint(b, "cursor"),
                        _ => e,
                    })?;
            }
            // Re-read the window in which transactions may still have been committing (H2).
            return Ok(Position(
                json!({"cursor": c, "key": null, "rewind_secs": t.rewind_secs}),
            ));
        }
        Ok(stored.clone())
    }

    fn read(&mut self, b: &StreamBinding, mode: Mode, from: &Position, limit: usize) -> Result<ReadBatch> {
        let t = self.table(b)?;
        let ncols = b.schema.columns.len();
        if !matches!(mode, Mode::Full | Mode::Cdc | Mode::Incremental) {
            return Err(Error::config(format!(
                "mode {} is not supported by the postgres source",
                mode.as_str()
            )));
        }
        let rows = match mode {
            Mode::Full | Mode::Cdc => {
                let after = key_from_position(b, from.get("after"))?;
                self.key_page("copy", b, after.as_ref(), limit, true)?
            }
            _ => {
                let cur = t
                    .cursor
                    .clone()
                    .ok_or_else(|| Error::internal("incremental stream without cursor"))?;
                let cexpr = |a: &str| format!("{a}.{}", quote_ident(&cur.name));
                let mut order = vec![cexpr("t")];
                order.extend(Self::key_exprs(b, "t"));
                let order = order.join(", ");
                let mut cond = format!("{} IS NOT NULL", cexpr("t"));
                if let Some(cv) = from.get("cursor") {
                    let mut obj = Map::new();
                    obj.insert(cur.name.clone(), cv.clone());
                    let key = key_from_position(b, from.get("key"))?;
                    if let Some(k) = &key {
                        Self::key_object(b, k, &mut obj);
                    }
                    let rq = format!(
                        "FROM jsonb_populate_record(NULL::{}, {}::jsonb) r",
                        t.info.qualified,
                        quote_literal(&serde_json::Value::Object(obj).to_string())
                    );
                    match key {
                        Some(_) => {
                            let mut r = vec![cexpr("r")];
                            r.extend(Self::key_exprs(b, "r"));
                            cond.push_str(&format!(" AND ({order}) > (SELECT {} {rq})", r.join(", ")));
                        }
                        None => {
                            let n = from.get("rewind_secs").and_then(|v| v.as_u64()).unwrap_or(0);
                            let back = if cur.ty == LogicalType::Int {
                                n.to_string()
                            } else {
                                format!("make_interval(secs => {n})")
                            };
                            cond.push_str(&format!(" AND {} >= (SELECT {} - {back} {rq})", cexpr("t"), cexpr("r")));
                        }
                    }
                }
                let sql = format!(
                    "SELECT {} FROM {} t WHERE {cond} ORDER BY {order}",
                    Self::select_list(b, &t),
                    t.info.qualified
                );
                self.conn.fetch(
                    &format!("incremental:{}", b.scope()),
                    &from.to_json_string(),
                    &sql,
                    limit,
                )?
            }
        };
        let records = Self::records(b, &rows)?;
        let exhausted = rows.len() < limit;
        let mut changes = Vec::with_capacity(records.len());
        for (row, record) in rows.iter().zip(records) {
            let deleted = t.soft_delete.is_some() && row.last().cloned().flatten().as_deref() == Some("t");
            changes.push(if deleted {
                Change::delete(b.index, record)
            } else {
                Change::upsert(b.index, record)
            });
        }
        let next = match (changes.last(), mode) {
            (None, _) => from.clone(),
            (Some(last), Mode::Incremental) => {
                let cur = t.cursor.as_ref().unwrap();
                let text = rows.last().unwrap()[ncols].clone();
                let cv = value_from_text(text, &cur.ty)?;
                // Round-trip check: the stored cursor must decode to the same value.
                value_from_json(&value_to_json(&cv), &cur.ty)?;
                Position(json!({"cursor": value_to_json(&cv), "key": last.record.key(&b.schema).to_json()}))
            }
            (Some(last), _) => Position(json!({"after": last.record.key(&b.schema).to_json()})),
        };
        self.conn.stopped_at(match mode {
            Mode::Incremental => next.to_json_string(),
            _ => next.get("after").cloned().unwrap_or_default().to_string(),
        });
        Ok(ReadBatch::new(changes, next, exhausted))
    }

    fn cdc_start(&mut self, cdc: &CdcConfig, bindings: &[StreamBinding], restart: bool) -> Result<Position> {
        self.start_cdc(cdc, bindings, restart)
    }

    fn cdc_read(
        &mut self,
        cdc: &CdcConfig,
        bindings: &[StreamBinding],
        from: &Position,
        limit: usize,
    ) -> Result<ReadBatch> {
        self.read_cdc(cdc, bindings, from, limit)
    }

    fn cdc_drop(&mut self, cdc: &CdcConfig) -> Result<bool> {
        self.drop_cdc(cdc)
    }

    fn diagnose(&mut self, mode: Mode, cdc: Option<&CdcConfig>, bindings: &[StreamBinding]) -> Result<Vec<Finding>> {
        self.diagnose_source(mode, cdc, bindings)
    }

    fn scan(&mut self, b: &StreamBinding, after: Option<&Key>, limit: usize) -> Result<Vec<Record>> {
        let rows = self.key_page("scan", b, after, limit, false)?;
        let records = Self::records(b, &rows)?;
        if let Some(last) = records.last() {
            self.conn.stopped_at(last.key(&b.schema).to_json().to_string());
        }
        Ok(records)
    }
}
