//! Catalog discovery: a table's columns (with base types for domains), its primary key and unique indexes.

use crate::{TableName, logical_type, pg_error, quote_ident};
use postgres::Client;
use syncforge_core::model::{Column, LogicalType};
use syncforge_core::{Error, Result};

#[derive(Debug, Clone)]
pub(crate) struct TableInfo {
    /// Fully quoted, schema-qualified name.
    pub qualified: String,
    pub columns: Vec<ColumnInfo>,
    pub primary_key: Vec<String>,
    /// Column sets of unique indexes (including the primary key), usable as `ON CONFLICT` targets.
    pub unique_keys: Vec<Vec<String>>,
}

#[derive(Debug, Clone)]
pub(crate) struct ColumnInfo {
    pub column: Column,
    pub has_default: bool,
    pub generated: bool,
}

impl TableInfo {
    pub fn column(&self, name: &str) -> Option<&ColumnInfo> {
        self.columns.iter().find(|c| c.column.name == name)
    }
}

pub(crate) fn describe(client: &mut Client, name: &str, context: &str) -> Result<TableInfo> {
    let t = crate::TableName::parse(name);
    let rel = client
        .query_opt(
            "SELECT c.oid::bigint, n.nspname::text, c.relname::text FROM pg_class c
             JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE c.oid = to_regclass($1) AND c.relkind IN ('r', 'p')",
            &[&t.quoted()],
        )
        .map_err(|e| pg_error(e, context))?;
    let Some(rel) = rel else {
        return Err(
            Error::schema(format!("{context}: table {name} does not exist (or is not a table)"))
                .with_hint("names are case-sensitive; write schema.table, e.g. public.orders"),
        );
    };
    let oid: i64 = rel.get(0);
    let qualified = TableName {
        schema: Some(rel.get(1)),
        table: rel.get(2),
    }
    .quoted();
    let rows = client
        .query(
            "SELECT a.attname::text, format_type(a.atttypid, a.atttypmod),
                    coalesce(bt.typname, t.typname)::text, coalesce(bt.typcategory, t.typcategory)::text,
                    coalesce(bt.typtype, t.typtype)::text, a.attnotnull, a.atthasdef, a.attgenerated <> ''
             FROM pg_attribute a
             JOIN pg_type t ON t.oid = a.atttypid
             LEFT JOIN pg_type bt ON t.typtype = 'd' AND bt.oid = t.typbasetype
             WHERE a.attrelid = $1::oid AND a.attnum > 0 AND NOT a.attisdropped
             ORDER BY a.attnum",
            &[&(oid as u32)],
        )
        .map_err(|e| pg_error(e, context))?;
    let columns = rows
        .iter()
        .map(|r| {
            let display: String = r.get(1);
            ColumnInfo {
                column: Column {
                    name: r.get(0),
                    ty: logical_type(r.get::<_, &str>(2), r.get::<_, &str>(3), r.get::<_, &str>(4), &display),
                    nullable: !r.get::<_, bool>(5),
                    native_type: display,
                },
                has_default: r.get(6),
                generated: r.get(7),
            }
        })
        .collect();
    let idx = client
        .query(
            "SELECT i.indisprimary, array_agg(a.attname::text ORDER BY k.ord)
             FROM pg_index i
             JOIN unnest(i.indkey) WITH ORDINALITY k(attnum, ord) ON true
             JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
             WHERE i.indrelid = $1::oid AND i.indisunique AND i.indpred IS NULL AND i.indexprs IS NULL AND i.indisvalid
             GROUP BY i.indexrelid, i.indisprimary",
            &[&(oid as u32)],
        )
        .map_err(|e| pg_error(e, context))?;
    let mut primary_key = Vec::new();
    let mut unique_keys = Vec::new();
    for r in idx {
        let cols: Vec<String> = r.get(1);
        if r.get::<_, bool>(0) {
            primary_key = cols.clone();
        }
        unique_keys.push(cols);
    }
    Ok(TableInfo {
        qualified,
        columns,
        primary_key,
        unique_keys,
    })
}

/// SQL expression of a column of alias `t` as text.
pub(crate) fn text_expr(alias: &str, column: &str) -> String {
    format!("{alias}.{}::text", quote_ident(column))
}

pub(crate) fn is_temporal_or_int(ty: &LogicalType) -> bool {
    matches!(
        ty,
        LogicalType::Int | LogicalType::Timestamp | LogicalType::TimestampTz | LogicalType::Date
    )
}
