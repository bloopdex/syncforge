//! PostgreSQL CDC (ADR-008): a logical replication slot with the built-in pgoutput plugin, read over SQL with
//! `pg_logical_slot_peek_binary_changes` (peek does not consume) and advanced with `pg_replication_slot_advance`
//! only up to a position the destination has committed. A crash between the destination commit and the advance
//! makes the next read see those transactions again; they are skipped by their commit LSN.

use crate::catalog::text_expr;
use crate::pgoutput::{Datum, Message, RelColumn, decode, format_lsn, parse_lsn};
use crate::source::PgSource;
use crate::{pg_error, quote_ident, quote_literal, value_from_text};
use serde_json::{Map, json};
use std::collections::HashMap;
use syncforge_core::config::{CdcConfig, Mode};
use syncforge_core::connector::{Finding, Health, Position, ReadBatch, StreamBinding};
use syncforge_core::model::{Change, Op, Origin, Record, Value, value_to_json};
use syncforge_core::{Error, ErrorKind, Result};

/// How a relation in the change log maps onto a stream.
struct Rel {
    stream: usize,
    /// For each synchronized column (binding order), its position in the logged tuple.
    pos: Vec<usize>,
    /// Replica identity FULL: the old tuple of an update holds the whole previous row.
    full: bool,
}

/// A change whose unchanged TOASTed columns still have to be read from the source.
struct Fill {
    at: usize,
    missing: Vec<usize>,
}

fn slot_error(e: Error, cdc: &CdcConfig) -> Error {
    let m = e.message.clone();
    if m.contains("42501") {
        e.with_hint("the source role needs the REPLICATION attribute: ALTER ROLE <role> REPLICATION")
    } else if m.contains("55000") && m.contains("wal_level") {
        e.with_hint("set wal_level = logical on the source server and restart it")
    } else if m.contains("53400") {
        e.with_hint("raise max_replication_slots on the source server, or drop unused slots")
    } else if m.contains("55006") {
        e.with_hint(format!("another process is using replication slot {}", cdc.slot))
    } else {
        e
    }
}

/// The publication publishes inserts, updates and deletes of every stream table, without row filters, and every
/// synchronized column: otherwise the snapshot and the change log would disagree.
pub(crate) fn check_publication(
    c: &mut postgres::Client,
    cdc: &CdcConfig,
    tables: &[(String, String, Vec<String>)],
    ctx: &str,
) -> Result<()> {
    let publ = c
        .query_opt(
            "SELECT pubinsert AND pubupdate AND pubdelete FROM pg_publication WHERE pubname = $1",
            &[&cdc.publication],
        )
        .map_err(|e| pg_error(e, ctx))?;
    match publ.map(|r| r.get::<_, bool>(0)) {
        None => {
            return Err(
                Error::schema(format!("{ctx}: publication {} does not exist", cdc.publication)).with_hint(format!(
                    "create it on the source: CREATE PUBLICATION {} FOR TABLE <the streams' tables>",
                    cdc.publication
                )),
            );
        }
        Some(false) => {
            return Err(Error::schema(format!(
                "{ctx}: publication {} does not publish inserts, updates and deletes",
                cdc.publication
            ))
            .with_hint(format!(
                "ALTER PUBLICATION {} SET (publish = 'insert, update, delete')",
                cdc.publication
            )));
        }
        Some(true) => {}
    }
    let v15: bool = c
        .query_one("SELECT current_setting('server_version_num')::int >= 150000", &[])
        .map_err(|e| pg_error(e, ctx))?
        .get(0);
    for (schema, name, cols) in tables {
        let q = if v15 {
            "SELECT rowfilter IS NOT NULL, attnames::text[] FROM pg_publication_tables
                     WHERE pubname = $1 AND schemaname = $2 AND tablename = $3"
        } else {
            "SELECT false, NULL::text[] FROM pg_publication_tables
                     WHERE pubname = $1 AND schemaname = $2 AND tablename = $3"
        };
        let row = c
            .query_opt(q, &[&cdc.publication, schema, name])
            .map_err(|e| pg_error(e, ctx))?;
        let qualified = format!("{}.{}", quote_ident(schema), quote_ident(name));
        let Some(row) = row else {
            return Err(Error::schema(format!(
                "{ctx}: publication {} does not include {qualified}",
                cdc.publication
            ))
            .with_hint(format!("ALTER PUBLICATION {} ADD TABLE {qualified}", cdc.publication)));
        };
        if row.get::<_, bool>(0) {
            return Err(Error::schema(format!(
                "{ctx}: publication {} filters rows of {qualified}; the snapshot would copy rows the change log omits",
                cdc.publication
            ))
            .with_hint("publish the table without a WHERE clause"));
        }
        if let Some(published) = row.get::<_, Option<Vec<String>>>(1)
            && let Some(c) = cols.iter().find(|c| !published.contains(c))
        {
            return Err(Error::schema(format!(
                "{ctx}: publication {} does not publish column {c} of {qualified}",
                cdc.publication
            ))
            .with_hint("publish every synchronized column (or none of the column list)"));
        }
    }
    Ok(())
}

fn malformed() -> Error {
    Error::state("malformed cdc checkpoint").with_hint("run with --resync to start over")
}

impl PgSource {
    pub(crate) fn start_cdc(&mut self, cdc: &CdcConfig, bindings: &[StreamBinding], restart: bool) -> Result<Position> {
        let tables: Vec<(String, String, Vec<String>)> = bindings
            .iter()
            .map(|b| {
                let t = self.table(b)?;
                Ok((
                    t.info.schema,
                    t.info.name,
                    b.schema.columns.iter().map(|c| c.name.clone()).collect(),
                ))
            })
            .collect::<Result<_>>()?;
        self.conn.close_portal();
        let lsn = self.conn.with(|c, ctx| {
            check_publication(c, cdc, &tables, ctx)?;
            if cdc.bidirectional {
                let v: i32 = c
                    .query_one("SELECT current_setting('server_version_num')::int", &[])
                    .map_err(|e| pg_error(e, ctx))?
                    .get(0);
                if v < 160000 {
                    return Err(Error::config(format!(
                        "{ctx}: a bidirectional pipeline needs PostgreSQL 16 or later at the source (pgoutput's origin \
                         filter)"
                    )));
                }
            }
            let slot = c
                .query_opt(
                    "SELECT plugin::text, database = current_database() FROM pg_replication_slots WHERE slot_name = $1",
                    &[&cdc.slot],
                )
                .map_err(|e| pg_error(e, ctx))?;
            if let Some(s) = slot {
                if s.get::<_, Option<String>>(0).as_deref() != Some("pgoutput")
                    || !s.get::<_, Option<bool>>(1).unwrap_or(false)
                {
                    return Err(Error::config(format!(
                        "{ctx}: replication slot {} exists but is not a pgoutput slot of this database",
                        cdc.slot
                    ))
                    .with_hint("choose another slot name in the pipeline's cdc block"));
                }
                if !restart {
                    return Err(Error::internal("cdc_start without restart on an existing slot"));
                }
                c.execute("SELECT pg_drop_replication_slot($1)", &[&cdc.slot])
                    .map_err(|e| slot_error(pg_error(e, ctx), cdc))?;
            }
            let lsn: String = c
                .query_one(
                    "SELECT lsn::text FROM pg_create_logical_replication_slot($1, 'pgoutput')",
                    &[&cdc.slot],
                )
                .map_err(|e| slot_error(pg_error(e, ctx), cdc))?
                .get(0);
            Ok(lsn)
        })?;
        Ok(Position(json!({ "lsn": lsn })))
    }

    pub(crate) fn drop_cdc(&mut self, cdc: &CdcConfig) -> Result<bool> {
        self.conn.close_portal();
        self.conn.with(|c, ctx| {
            let exists = c
                .query_opt(
                    "SELECT 1 FROM pg_replication_slots WHERE slot_name = $1 AND database = current_database()",
                    &[&cdc.slot],
                )
                .map_err(|e| pg_error(e, ctx))?
                .is_some();
            if exists {
                c.execute("SELECT pg_drop_replication_slot($1)", &[&cdc.slot])
                    .map_err(|e| slot_error(pg_error(e, ctx), cdc))?;
            }
            Ok(exists)
        })
    }

    pub(crate) fn read_cdc(
        &mut self,
        cdc: &CdcConfig,
        bindings: &[StreamBinding],
        from: &Position,
        limit: usize,
    ) -> Result<ReadBatch> {
        let from_lsn = from.get("lsn").and_then(|v| v.as_str()).ok_or_else(malformed)?;
        let from_lsn = parse_lsn(from_lsn).map_err(|_| malformed())?;
        let limit_i32 = i32::try_from(limit).unwrap_or(i32::MAX);
        self.conn.close_portal();
        let (rows, flushed) = self.conn.with(|c, ctx| {
            let slot = c
                .query_opt(
                    "SELECT confirmed_flush_lsn::text FROM pg_replication_slots
                     WHERE slot_name = $1 AND database = current_database()",
                    &[&cdc.slot],
                )
                .map_err(|e| pg_error(e, ctx))?;
            let Some(Some(confirmed)) = slot.map(|r| r.get::<_, Option<String>>(0)) else {
                return Err(
                    Error::state(format!("{ctx}: replication slot {} does not exist", cdc.slot)).with_hint(
                        "the slot was dropped, so changes may be lost; run with --resync to take a new snapshot",
                    ),
                );
            };
            let confirmed = parse_lsn(&confirmed)?;
            if confirmed > from_lsn {
                return Err(Error::state(format!(
                    "{ctx}: replication slot {} is ahead of this pipeline's checkpoint; another consumer took changes",
                    cdc.slot
                ))
                .with_hint("give each pipeline its own slot, then run with --resync"));
            }
            if confirmed < from_lsn {
                // Everything up to `from` is committed at the destination: release it.
                c.execute(
                    "SELECT pg_replication_slot_advance($1, $2::text::pg_lsn)",
                    &[&cdc.slot, &format_lsn(from_lsn)],
                )
                .map_err(|e| slot_error(pg_error(e, ctx), cdc))?;
            }
            // The peek decodes at least this far; with nothing beyond, the position can move past transactions that
            // produced no rows (unpublished tables, filtered origins), so the slot does not retain their WAL.
            let flushed: String = c
                .query_one(
                    "SELECT (CASE WHEN pg_is_in_recovery() THEN pg_last_wal_replay_lsn()
                                  ELSE pg_current_wal_flush_lsn() END)::text",
                    &[],
                )
                .map_err(|e| pg_error(e, ctx))?
                .get(0);
            // Bidirectional: leave out changes written under a replication origin (the other direction's applies).
            let sql = if cdc.bidirectional {
                "SELECT data FROM pg_logical_slot_peek_binary_changes($1, NULL, $2,
                    'proto_version', '1', 'publication_names', $3, 'origin', 'none')"
            } else {
                "SELECT data FROM pg_logical_slot_peek_binary_changes($1, NULL, $2,
                    'proto_version', '1', 'publication_names', $3)"
            };
            let rows = c
                .query(sql, &[&cdc.slot, &limit_i32, &cdc.publication])
                .map_err(|e| slot_error(pg_error(e, ctx), cdc))?;
            Ok((
                rows.into_iter().map(|r| r.get(0)).collect::<Vec<Vec<u8>>>(),
                parse_lsn(&flushed)?,
            ))
        })?;
        let exhausted = rows.len() < limit;
        let mut rels: HashMap<u32, Option<Rel>> = HashMap::new();
        let mut out: Vec<Change> = Vec::new();
        let mut fills: Vec<Fill> = Vec::new();
        let mut txn: Vec<(Change, Vec<usize>)> = Vec::new();
        let mut last = from_lsn;
        let mut committed_us = 0i64;
        for data in &rows {
            match decode(data)? {
                Message::Begin { commit_ts, .. } => {
                    txn.clear();
                    committed_us = commit_ts.saturating_add(PG_EPOCH_US);
                }
                Message::Relation {
                    oid,
                    namespace,
                    name,
                    replica_identity,
                    columns,
                } => {
                    let rel = self.map_relation(bindings, &namespace, &name, replica_identity, &columns)?;
                    rels.insert(oid, rel);
                }
                Message::Insert { rel, new } => {
                    if let Some(r) = relation(&rels, rel)? {
                        let (record, missing) = record(bindings, r, &new, None)?;
                        txn.push((
                            change(
                                r,
                                Op::Upsert,
                                record,
                                Origin {
                                    committed_us,
                                    inserted: true,
                                },
                            ),
                            missing,
                        ));
                    }
                }
                Message::Update { rel, old, new } => {
                    if let Some(r) = relation(&rels, rel)? {
                        let b = &bindings[r.stream];
                        let prior = old.as_deref().filter(|_| r.full);
                        let (record, missing) = record(bindings, r, &new, prior)?;
                        let mut moved = false;
                        if let Some(old) = &old {
                            let (old_rec, _) = record_key_only(bindings, r, old)?;
                            if old_rec.key(&b.schema) != record.key(&b.schema) {
                                txn.push((
                                    change(
                                        r,
                                        Op::Delete,
                                        old_rec,
                                        Origin {
                                            committed_us,
                                            inserted: false,
                                        },
                                    ),
                                    Vec::new(),
                                ));
                                moved = true;
                            }
                        }
                        txn.push((
                            change(
                                r,
                                Op::Upsert,
                                record,
                                Origin {
                                    committed_us,
                                    inserted: moved,
                                },
                            ),
                            missing,
                        ));
                    }
                }
                Message::Delete { rel, old } => {
                    if let Some(r) = relation(&rels, rel)? {
                        let (old_rec, _) = record_key_only(bindings, r, &old)?;
                        txn.push((
                            change(
                                r,
                                Op::Delete,
                                old_rec,
                                Origin {
                                    committed_us,
                                    inserted: false,
                                },
                            ),
                            Vec::new(),
                        ));
                    }
                }
                Message::Truncate { rels: truncated } => {
                    for oid in truncated {
                        if let Some(r) = relation(&rels, oid)? {
                            return Err(Error::schema(format!(
                                "{} was truncated at the source; a truncate cannot be applied as row changes",
                                bindings[r.stream].config.source
                            ))
                            .with_hint(format!(
                                "run with --resync to copy it again; to ignore truncates, ALTER PUBLICATION {} SET \
                                 (publish = 'insert, update, delete')",
                                cdc.publication
                            )));
                        }
                    }
                }
                Message::Commit { end_lsn } => {
                    if end_lsn > from_lsn {
                        for (c, missing) in txn.drain(..) {
                            if !missing.is_empty() {
                                fills.push(Fill { at: out.len(), missing });
                            }
                            out.push(c);
                        }
                        last = end_lsn;
                    } else {
                        txn.clear();
                    }
                }
                Message::Other(_) => {}
            }
        }
        if exhausted {
            last = last.max(flushed);
        }
        let out = self.fill_unchanged(bindings, out, fills)?;
        Ok(ReadBatch {
            changes: out,
            next: Position(json!({ "lsn": format_lsn(last) })),
            exhausted,
        })
    }

    fn map_relation(
        &self,
        bindings: &[StreamBinding],
        namespace: &str,
        name: &str,
        replica_identity: u8,
        columns: &[RelColumn],
    ) -> Result<Option<Rel>> {
        for b in bindings {
            let t = self.table(b)?;
            if t.info.schema != namespace || t.info.name != name {
                continue;
            }
            let mut pos = Vec::with_capacity(b.schema.columns.len());
            for col in &b.schema.columns {
                let i = columns.iter().position(|c| c.name == col.name).ok_or_else(|| {
                    Error::schema(format!(
                        "{}: column {} is no longer in the source table",
                        t.info.qualified, col.name
                    ))
                    .with_hint("a synchronized column was dropped or renamed: update the stream's columns and the destination, then run with --resync")
                })?;
                let known = t.info.column(&col.name).map(|c| c.type_oid);
                if known != Some(columns[i].type_oid) {
                    return Err(Error::schema(format!(
                        "{}: column {} changed type at the source",
                        t.info.qualified, col.name
                    ))
                    .with_hint("update the destination column to a compatible type, then run with --resync"));
                }
                pos.push(i);
            }
            return Ok(Some(Rel {
                stream: b.index,
                pos,
                full: replica_identity == b'f',
            }));
        }
        Ok(None)
    }

    /// Unchanged TOASTed values are not in the log. They are read from the source's current row: a later change
    /// to the same row is applied after this one anyway. A row that no longer exists was deleted later, and that
    /// delete follows in the log, so its change is dropped.
    fn fill_unchanged(
        &mut self,
        bindings: &[StreamBinding],
        out: Vec<Change>,
        fills: Vec<Fill>,
    ) -> Result<Vec<Change>> {
        if fills.is_empty() {
            return Ok(out);
        }
        let mut out: Vec<Option<Change>> = out.into_iter().map(Some).collect();
        let mut by_stream: HashMap<usize, Vec<Fill>> = HashMap::new();
        for f in fills {
            let s = out[f.at].as_ref().map(|c| c.stream).unwrap_or_default();
            by_stream.entry(s).or_default().push(f);
        }
        for (s, fills) in by_stream {
            let b = &bindings[s];
            let t = self.table(b)?;
            let keys: Vec<serde_json::Value> = fills
                .iter()
                .filter_map(|f| out[f.at].as_ref())
                .map(|c| {
                    let mut obj = Map::new();
                    for &i in &b.schema.key {
                        obj.insert(b.schema.columns[i].name.clone(), value_to_json(&c.record.values[i]));
                    }
                    serde_json::Value::Object(obj)
                })
                .collect();
            let cols: Vec<String> = b.schema.columns.iter().map(|c| text_expr("t", &c.name)).collect();
            let on: Vec<String> = b
                .schema
                .key
                .iter()
                .map(|&i| {
                    let k = quote_ident(&b.schema.columns[i].name);
                    format!("t.{k} = r.{k}")
                })
                .collect();
            let sql = format!(
                "SELECT {} FROM {tbl} t JOIN jsonb_populate_recordset(NULL::{tbl}, {}::jsonb) r ON {}",
                cols.join(", "),
                quote_literal(&serde_json::Value::Array(keys).to_string()),
                on.join(" AND "),
                tbl = t.info.qualified,
            );
            let rows = self
                .conn
                .with(|c, ctx| c.query(sql.as_str(), &[]).map_err(|e| pg_error(e, ctx)))?;
            let mut current = HashMap::new();
            for row in rows {
                let values = b
                    .schema
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(i, c)| value_from_text(row.get::<_, Option<String>>(i), &c.ty))
                    .collect::<Result<Vec<_>>>()?;
                let rec = Record { values };
                current.insert(rec.key(&b.schema).hash_hex(), rec);
            }
            for f in fills {
                let Some(c) = out[f.at].as_mut() else { continue };
                match current.get(&c.record.key(&b.schema).hash_hex()) {
                    Some(now) => {
                        for i in f.missing {
                            c.record.values[i] = now.values[i].clone();
                        }
                    }
                    None => out[f.at] = None,
                }
            }
        }
        Ok(out.into_iter().flatten().collect())
    }
}

fn relation(rels: &HashMap<u32, Option<Rel>>, oid: u32) -> Result<Option<&Rel>> {
    match rels.get(&oid) {
        Some(r) => Ok(r.as_ref()),
        None => Err(Error::internal(format!(
            "change for relation {oid} before its description"
        ))),
    }
}

fn change(r: &Rel, op: Op, record: Record, origin: Origin) -> Change {
    match op {
        Op::Upsert => Change::upsert(r.stream, record),
        Op::Delete => Change::delete(r.stream, record),
    }
    .with_origin(origin)
}

/// Microseconds from the Unix epoch to the PostgreSQL epoch (2000-01-01).
const PG_EPOCH_US: i64 = 946_684_800_000_000;

fn datum(d: &Datum, ty: &syncforge_core::model::LogicalType) -> Result<Option<Value>> {
    match d {
        Datum::Null => Ok(Some(Value::Null)),
        Datum::Text(s) => value_from_text(Some(s.clone()), ty).map(Some),
        Datum::Unchanged => Ok(None),
    }
}

/// The row of a tuple in binding order, and the columns it did not carry (unchanged TOASTed values) that `prior`
/// (the full old row) could not supply either.
fn record(
    bindings: &[StreamBinding],
    r: &Rel,
    tuple: &[Datum],
    prior: Option<&[Datum]>,
) -> Result<(Record, Vec<usize>)> {
    let b = &bindings[r.stream];
    let mut values = Vec::with_capacity(r.pos.len());
    let mut missing = Vec::new();
    for (i, (&p, col)) in r.pos.iter().zip(&b.schema.columns).enumerate() {
        let d = tuple
            .get(p)
            .ok_or_else(|| Error::internal("logged tuple is shorter than its relation"))?;
        let v = match datum(d, &col.ty)? {
            Some(v) => Some(v),
            None => match prior.and_then(|o| o.get(p)) {
                Some(o) => datum(o, &col.ty)?,
                None => None,
            },
        };
        values.push(v.unwrap_or_else(|| {
            missing.push(i);
            Value::Null
        }));
    }
    // Unchanged values are filled by looking the row up by key, so the key itself must be present.
    if let Some(&i) = missing.iter().find(|i| b.schema.key.contains(i)) {
        return Err(Error::schema(format!(
            "stream {}: key column {} arrived without its value (an unchanged out-of-line value)",
            b.scope(),
            b.schema.columns[i].name
        ))
        .with_hint("set REPLICA IDENTITY FULL on the table so the log carries the whole old row"));
    }
    Ok((Record { values }, missing))
}

/// An old-key or old-row tuple as a record: the key columns set, the others as logged (NULL when not logged).
fn record_key_only(bindings: &[StreamBinding], r: &Rel, tuple: &[Datum]) -> Result<(Record, Vec<usize>)> {
    let b = &bindings[r.stream];
    let (rec, _) = record(bindings, r, tuple, None)?;
    if b.schema.key.iter().any(|&i| rec.values[i] == Value::Null) {
        return Err(Error::new(
            ErrorKind::Schema,
            format!(
                "{}: the change log did not carry the key of a deleted or re-keyed row",
                b.config.source
            ),
        )
        .with_hint("the table's replica identity must cover the stream's key (see docs/connectors.md)"));
    }
    Ok((rec, Vec::new()))
}

/// WAL retained by a slot above which `doctor` warns.
const LAG_WARN_BYTES: i64 = 1 << 30;

impl PgSource {
    /// `syncforge doctor` checks: cursor indexes (incremental); server settings, privileges, publication and slot
    /// health (cdc). Read-only.
    pub(crate) fn diagnose_source(
        &mut self,
        mode: Mode,
        cdc: Option<&CdcConfig>,
        bindings: &[StreamBinding],
    ) -> Result<Vec<Finding>> {
        let mut out = Vec::new();
        let mut tables = Vec::new();
        for b in bindings {
            let t = self.table(b)?;
            tables.push((t.info.schema, t.info.name, t.info.qualified, b.config.cursor.clone()));
        }
        self.conn.close_portal();
        if mode == Mode::Incremental {
            for (_, _, qualified, cursor) in &tables {
                let Some(cursor) = cursor else { continue };
                let indexed: bool = self.conn.with(|c, ctx| {
                    c.query_one(
                        "SELECT EXISTS (SELECT 1 FROM pg_index i JOIN pg_attribute a
                           ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0]
                         WHERE i.indrelid = $1::text::regclass AND a.attname = $2)",
                        &[qualified, cursor],
                    )
                    .map(|r| r.get(0))
                    .map_err(|e| pg_error(e, ctx))
                })?;
                out.push(if indexed {
                    Finding::new(format!("cursor index {qualified}"), Health::Ok, format!("an index starts with {cursor}"))
                } else {
                    Finding::new(
                        format!("cursor index {qualified}"),
                        Health::Warn,
                        format!("no index starts with {cursor}: every run scans the whole table (CREATE INDEX ON {qualified} ({cursor}))"),
                    )
                });
            }
        }
        let Some(cdc) = cdc else { return Ok(out) };
        let (wal_level, replication): (String, bool) = self.conn.with(|c, ctx| {
            c.query_one(
                "SELECT current_setting('wal_level'), rolreplication OR rolsuper FROM pg_roles WHERE rolname = current_user",
                &[],
            )
            .map(|r| (r.get(0), r.get(1)))
            .map_err(|e| pg_error(e, ctx))
        })?;
        out.push(match wal_level.as_str() {
            "logical" => Finding::new("wal_level", Health::Ok, "logical"),
            other => Finding::new(
                "wal_level",
                Health::Fail,
                format!("{other}: cdc needs wal_level = logical (set it and restart the server)"),
            ),
        });
        out.push(if replication {
            Finding::new(
                "replication privilege",
                Health::Ok,
                "the source role may use replication slots",
            )
        } else {
            Finding::new(
                "replication privilege",
                Health::Fail,
                "the source role lacks the REPLICATION attribute (ALTER ROLE <role> REPLICATION)",
            )
        });
        if cdc.bidirectional {
            // This server is also the other direction's destination, which compares commit times.
            let (version, track): (i32, bool) = self.conn.with(|c, ctx| {
                c.query_one(
                    "SELECT current_setting('server_version_num')::int, current_setting('track_commit_timestamp')::bool",
                    &[],
                )
                .map(|r| (r.get(0), r.get(1)))
                .map_err(|e| pg_error(e, ctx))
            })?;
            out.push(if version >= 160000 {
                Finding::new(
                    "bidirectional",
                    Health::Ok,
                    "PostgreSQL 16+: the change log can leave out replicated changes",
                )
            } else {
                Finding::new(
                    "bidirectional",
                    Health::Fail,
                    "a bidirectional pipeline needs PostgreSQL 16 or later at the source",
                )
            });
            out.push(if track {
                Finding::new("track_commit_timestamp", Health::Ok, "on")
            } else {
                Finding::new(
                    "track_commit_timestamp",
                    Health::Fail,
                    "off: the paired pipeline writing this database resolves conflicts by commit time (set it on and restart)",
                )
            });
        }
        let pub_tables: Vec<(String, String, Vec<String>)> = tables
            .iter()
            .zip(bindings)
            .map(|((s, n, ..), b)| {
                (
                    s.clone(),
                    n.clone(),
                    b.schema.columns.iter().map(|c| c.name.clone()).collect(),
                )
            })
            .collect();
        let check = format!("publication {}", cdc.publication);
        out.push(
            match self.conn.with(|c, ctx| check_publication(c, cdc, &pub_tables, ctx)) {
                Ok(()) => Finding::new(
                    check,
                    Health::Ok,
                    "publishes every stream's inserts, updates and deletes",
                ),
                Err(e) => Finding::from_error(check, &e),
            },
        );
        let slot = self.conn.with(|c, ctx| {
            c.query_opt(
                "SELECT active, wal_status, pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint
                 FROM pg_replication_slots WHERE slot_name = $1 AND database = current_database()",
                &[&cdc.slot],
            )
            .map_err(|e| pg_error(e, ctx))
        })?;
        let check = format!("replication slot {}", cdc.slot);
        out.push(match slot {
            None => Finding::new(
                check,
                Health::Warn,
                "does not exist: the first run creates it; after a run, the pipeline needs --resync",
            ),
            Some(r) => {
                let (active, status, lag): (bool, Option<String>, Option<i64>) = (r.get(0), r.get(1), r.get(2));
                let lag = lag.unwrap_or(0);
                let retained = format!("retains {} MiB of WAL", lag / (1 << 20));
                match status.as_deref() {
                    Some("lost") => Finding::new(
                        check,
                        Health::Fail,
                        "the server removed WAL it needed (wal_status lost): run --resync",
                    ),
                    Some("unreserved") => Finding::new(
                        check,
                        Health::Warn,
                        format!("{retained}; past max_wal_size and at risk of being lost: run the pipeline now"),
                    ),
                    _ if active => Finding::new(check, Health::Warn, format!("{retained}; in use by another session")),
                    _ if lag > LAG_WARN_BYTES => Finding::new(
                        check,
                        Health::Warn,
                        format!("{retained}: run the pipeline more often, or drop-slot it if retired"),
                    ),
                    _ => Finding::new(check, Health::Ok, retained),
                }
            }
        });
        Ok(out)
    }
}
