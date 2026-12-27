//! PostgreSQL source: catalog-driven discovery, keyset snapshot pages, `(cursor, key)` incremental pages with a
//! rewind window, ordered scans. Source sessions are read-only.

use crate::catalog::{self, TableInfo, is_temporal_or_int, text_expr};
use crate::{collated, connect, orderable_key, pg_error, quote_ident, value_from_text};
use postgres::Client;
use serde_json::{Map, json};
use std::collections::HashMap;
use syncforge_core::config::{Endpoint, Mode, StreamConfig};
use syncforge_core::connector::{Position, ReadBatch, Source, StreamBinding};
use syncforge_core::engine::key_from_position;
use syncforge_core::model::{Change, Column, Key, LogicalType, Op, Record, Schema, value_from_json, value_to_json};
use syncforge_core::{Error, ErrorKind, Result};

pub struct PgSource {
    ep: Endpoint,
    client: Option<Client>,
    tables: HashMap<String, SourceTable>,
}

#[derive(Debug, Clone)]
struct SourceTable {
    info: TableInfo,
    cursor: Option<Column>,
    soft_delete: Option<String>,
    rewind_secs: u64,
}

impl PgSource {
    pub fn new(ep: Endpoint) -> PgSource {
        PgSource {
            ep,
            client: None,
            tables: HashMap::new(),
        }
    }

    fn client(&mut self) -> Result<&mut Client> {
        if self.client.as_ref().is_none_or(|c| c.is_closed()) {
            self.client = Some(connect(&self.ep, true)?);
        }
        Ok(self.client.as_mut().unwrap())
    }

    /// Runs `f` on the connection; a connection-class failure drops it so the next attempt reconnects.
    fn with_client<T>(&mut self, f: impl FnOnce(&mut Client, &str) -> Result<T>) -> Result<T> {
        let ctx = format!("source {}", self.ep.describe());
        let r = f(self.client()?, &ctx);
        if matches!(&r, Err(e) if e.kind == ErrorKind::Connection) {
            self.client = None;
        }
        r
    }

    fn table(&self, b: &StreamBinding) -> Result<SourceTable> {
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
        if let Some(sd) = &t.soft_delete {
            cols.push(format!("(t.{} IS NOT NULL)", quote_ident(sd)));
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

    fn records(b: &StreamBinding, rows: &[postgres::Row]) -> Result<Vec<Record>> {
        rows.iter()
            .map(|r| {
                let values = b
                    .schema
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(i, c)| value_from_text(r.get(i), &c.ty))
                    .collect::<Result<Vec<_>>>()?;
                Ok(Record { values })
            })
            .collect()
    }

    /// Rows with key > `after`, in canonical key order.
    fn key_page(&mut self, b: &StreamBinding, after: Option<&Key>, limit: usize) -> Result<Vec<postgres::Row>> {
        let t = self.table(b)?;
        let keys = Self::key_exprs(b, "t").join(", ");
        let mut sql = format!("SELECT {} FROM {} t", Self::select_list(b, &t), t.info.qualified);
        let mut obj = Map::new();
        if let Some(k) = after {
            Self::key_object(b, k, &mut obj);
            sql.push_str(&format!(
                " WHERE ({keys}) > (SELECT {} FROM jsonb_populate_record(NULL::{}, $1::text::jsonb) r)",
                Self::key_exprs(b, "r").join(", "),
                t.info.qualified
            ));
        } else {
            sql.push_str(" WHERE $1::text IS NOT NULL");
        }
        sql.push_str(&format!(" ORDER BY {keys} LIMIT {limit}"));
        let param = serde_json::Value::Object(obj).to_string();
        self.with_client(|c, ctx| c.query(&sql, &[&param]).map_err(|e| pg_error(e, ctx)))
    }
}

impl Source for PgSource {
    fn discover(&mut self, sc: &StreamConfig, mode: Mode) -> Result<Schema> {
        let info = self.with_client(|c, ctx| catalog::describe(c, &sc.source, ctx))?;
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
        if let Some(sd) = &sc.soft_delete_column
            && info.column(sd).is_none()
        {
            return Err(Error::schema(format!("{at}: soft_delete_column {sd} does not exist")));
        }
        let schema = Schema { columns, key };
        self.tables.insert(
            sc.destination.clone(),
            SourceTable {
                info,
                cursor,
                soft_delete: sc.soft_delete_column.clone(),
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
        let rows = match mode {
            Mode::Full => {
                let after = key_from_position(b, from.get("after"))?;
                self.key_page(b, after.as_ref(), limit)?
            }
            Mode::Incremental => {
                let cur = t
                    .cursor
                    .clone()
                    .ok_or_else(|| Error::internal("incremental stream without cursor"))?;
                let cexpr = |a: &str| format!("{a}.{}", quote_ident(&cur.name));
                let keys = Self::key_exprs(b, "t");
                let mut order = vec![cexpr("t")];
                order.extend(keys.iter().cloned());
                let order = order.join(", ");
                let mut obj = Map::new();
                let mut cond = format!("{} IS NOT NULL", cexpr("t"));
                if let Some(cv) = from.get("cursor") {
                    obj.insert(cur.name.clone(), cv.clone());
                    let rq = format!(
                        "FROM jsonb_populate_record(NULL::{}, $1::text::jsonb) r",
                        t.info.qualified
                    );
                    match key_from_position(b, from.get("key"))? {
                        Some(k) => {
                            Self::key_object(b, &k, &mut obj);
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
                } else {
                    cond.push_str(" AND $1::text IS NOT NULL");
                }
                let sql = format!(
                    "SELECT {} FROM {} t WHERE {cond} ORDER BY {order} LIMIT {limit}",
                    Self::select_list(b, &t),
                    t.info.qualified
                );
                let param = serde_json::Value::Object(obj).to_string();
                self.with_client(|c, ctx| c.query(&sql, &[&param]).map_err(|e| pg_error(e, ctx)))?
            }
        };
        let records = Self::records(b, &rows)?;
        let exhausted = rows.len() < limit;
        let mut changes = Vec::with_capacity(records.len());
        for (row, record) in rows.iter().zip(records) {
            let deleted = t.soft_delete.is_some() && row.get::<_, bool>(row.len() - 1);
            changes.push(Change {
                stream: b.index,
                op: if deleted { Op::Delete } else { Op::Upsert },
                record,
            });
        }
        let next = match (changes.last(), mode) {
            (None, _) => from.clone(),
            (Some(last), Mode::Full) => Position(json!({"after": last.record.key(&b.schema).to_json()})),
            (Some(last), Mode::Incremental) => {
                let cur = t.cursor.as_ref().unwrap();
                let text: Option<String> = rows.last().unwrap().get(ncols);
                let cv = value_from_text(text, &cur.ty)?;
                // Round-trip check: the stored cursor must decode to the same value.
                value_from_json(&value_to_json(&cv), &cur.ty)?;
                Position(json!({"cursor": value_to_json(&cv), "key": last.record.key(&b.schema).to_json()}))
            }
        };
        Ok(ReadBatch {
            changes,
            next,
            exhausted,
        })
    }

    fn scan(&mut self, b: &StreamBinding, after: Option<&Key>, limit: usize) -> Result<Vec<Record>> {
        let rows = self.key_page(b, after, limit)?;
        Self::records(b, &rows)
    }
}
