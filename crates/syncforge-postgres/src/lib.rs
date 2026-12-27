//! PostgreSQL connector: source (full and incremental reads) and destination (transactional batch apply with the
//! checkpoint in the same transaction). docs/connectors/postgres.md.
//!
//! Values leave PostgreSQL as text (`::text`) and enter it as one JSON parameter per batch, typed by the
//! destination table itself (`jsonb_populate_recordset(NULL::table, $1)`), under fixed session settings — so no
//! SQL is ever built from values, and every conversion happens in the server's own input functions.

mod catalog;
mod cdc;
mod conn;
mod destination;
mod pgoutput;
mod source;
mod tls;

pub use destination::PgDestination;
pub use source::PgSource;

use postgres::config::SslMode;
use postgres::{Client, Config, NoTls};
use std::str::FromStr;
use syncforge_core::config::{Endpoint, TlsMode};
use syncforge_core::model::{LogicalType, Value, parse_float, unhex};
use syncforge_core::{Error, ErrorKind, Result};

/// Settings that fix the text forms SyncForge reads and writes.
const SESSION: &str = "SET TimeZone = 'UTC'; SET DateStyle = 'ISO, YMD'; SET IntervalStyle = 'postgres'; \
                       SET extra_float_digits = 3; SET bytea_output = 'hex'; \
                       SET standard_conforming_strings = on";

pub(crate) fn connect(ep: &Endpoint, read_only: bool) -> Result<Client> {
    let url = ep
        .url
        .as_deref()
        .ok_or_else(|| Error::config("postgres endpoint without url"))?;
    let mut cfg = Config::from_str(url).map_err(|e| Error::config(format!("invalid postgres url: {e}")))?;
    cfg.application_name("syncforge").connect_timeout(ep.connect_timeout);
    // The password exists only inside this Config; it is never formatted, logged or stored.
    if let Some(r) = &ep.password {
        cfg.password(r.resolve()?.expose());
    }
    let describe = ep.describe();
    let mut client = match ep.tls {
        TlsMode::Disable => cfg.ssl_mode(SslMode::Disable).connect(NoTls),
        TlsMode::Require | TlsMode::VerifyFull => {
            let tls = tokio_postgres_rustls::MakeRustlsConnect::new(tls::client_config(ep)?);
            cfg.ssl_mode(SslMode::Require).connect(tls)
        }
    }
    .map_err(|e| pg_error(e, &describe))?;
    let mut setup = format!(
        "{SESSION}; SET statement_timeout = {}",
        ep.statement_timeout.as_millis()
    );
    if read_only {
        setup.push_str("; SET default_transaction_read_only = on");
    }
    client.batch_execute(&setup).map_err(|e| pg_error(e, &describe))?;
    Ok(client)
}

/// Maps a driver error to a typed error. The message names the endpoint by its redacted description and never
/// includes the error's DETAIL, which can quote row values.
pub(crate) fn pg_error(e: postgres::Error, context: &str) -> Error {
    if let Some(db) = e.as_db_error() {
        let code = db.code().code();
        let kind = match code {
            c if c.starts_with("08") => ErrorKind::Connection,
            "40001" | "40P01" | "53300" | "57P01" | "57P02" | "57P03" => ErrorKind::Connection,
            "57014" => ErrorKind::Timeout,
            c if c.starts_with("28") => ErrorKind::Auth,
            c if c.starts_with("22") || c.starts_with("23") => ErrorKind::InvalidRecord,
            "42P01" | "42703" | "42704" | "3F000" => ErrorKind::Schema,
            "42501" => ErrorKind::Auth,
            _ => ErrorKind::Database,
        };
        let message = if kind == ErrorKind::InvalidRecord {
            let names: Vec<&str> = [db.schema(), db.table(), db.column(), db.datatype(), db.constraint()]
                .into_iter()
                .flatten()
                .collect();
            redact_values(db.message(), &names)
        } else {
            db.message().to_string()
        };
        return Error::new(kind, format!("{context}: {message} (SQLSTATE {code})"));
    }
    // No server error: the connection failed or broke (refused, reset, closed, TLS).
    Error::new(ErrorKind::Connection, format!("{context}: {e}"))
        .with_hint("check that the server is reachable and the url, tls and credentials are right")
}

pub(crate) fn quote_literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

pub(crate) fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

/// `schema.table` or `table` (resolved against the search path).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TableName {
    pub schema: Option<String>,
    pub table: String,
}

impl TableName {
    pub fn parse(s: &str) -> TableName {
        match s.split_once('.') {
            Some((sc, t)) => TableName {
                schema: Some(sc.to_string()),
                table: t.to_string(),
            },
            None => TableName {
                schema: None,
                table: s.to_string(),
            },
        }
    }
    pub fn quoted(&self) -> String {
        match &self.schema {
            Some(s) => format!("{}.{}", quote_ident(s), quote_ident(&self.table)),
            None => quote_ident(&self.table),
        }
    }
}

/// Logical type of a PostgreSQL base type name (`pg_type.typname`) and category.
pub(crate) fn logical_type(typname: &str, typcategory: &str, typtype: &str, display: &str) -> LogicalType {
    match typname {
        "bool" => LogicalType::Bool,
        "int2" | "int4" | "int8" => LogicalType::Int,
        "float4" | "float8" => LogicalType::Float,
        "numeric" => LogicalType::Decimal,
        "text" | "varchar" | "bpchar" | "name" => LogicalType::Text,
        "bytea" => LogicalType::Bytes,
        "date" => LogicalType::Date,
        "time" => LogicalType::Time,
        "timestamp" => LogicalType::Timestamp,
        "timestamptz" => LogicalType::TimestampTz,
        "uuid" => LogicalType::Uuid,
        // json keeps its exact text (key order, whitespace, duplicate keys); only jsonb is normalized.
        "jsonb" => LogicalType::Json,
        _ if typtype == "e" => LogicalType::Text,
        _ => {
            let _ = typcategory;
            LogicalType::Other(display.to_string())
        }
    }
}

/// Parses the text form of a value (session settings fixed by [`SESSION`]).
pub(crate) fn value_from_text(text: Option<String>, ty: &LogicalType) -> Result<Value> {
    let Some(s) = text else { return Ok(Value::Null) };
    let bad = |s: &str| Error::internal(format!("unexpected {} text form ({} bytes)", ty.name(), s.len()));
    Ok(match ty {
        LogicalType::Bool => match s.as_str() {
            "t" | "true" => Value::Bool(true),
            "f" | "false" => Value::Bool(false),
            _ => return Err(bad(&s)),
        },
        LogicalType::Int => Value::Int(s.parse().map_err(|_| bad(&s))?),
        LogicalType::Float => Value::Float(parse_float(&s).ok_or_else(|| bad(&s))?),
        LogicalType::Decimal => Value::Decimal(s),
        LogicalType::Text => Value::Text(s),
        LogicalType::Bytes => Value::Bytes(s.strip_prefix("\\x").and_then(unhex).ok_or_else(|| bad(&s))?),
        LogicalType::Date => Value::Date(s),
        LogicalType::Time => Value::Time(s),
        LogicalType::Timestamp => Value::Timestamp(s),
        LogicalType::TimestampTz => Value::TimestampTz(s),
        LogicalType::Uuid => Value::Uuid(s),
        LogicalType::Json => Value::Json(serde_json::from_str(&s).map_err(|_| bad(&s))?),
        LogicalType::Other(t) => Value::Other {
            type_name: t.clone(),
            text: s,
        },
    })
}

/// Types whose PostgreSQL order (with `COLLATE "C"` for text) equals SyncForge's canonical order, so keyset
/// paging and ordered reconciliation agree on both sides.
pub(crate) fn orderable_key(ty: &LogicalType) -> bool {
    !matches!(ty, LogicalType::Json | LogicalType::Other(_))
}

pub(crate) fn collated(expr: &str, ty: &LogicalType) -> String {
    if *ty == LogicalType::Text {
        // The cast lets enum keys (text in the canonical model, but not collatable) order the same way.
        format!("({expr})::text COLLATE \"C\"")
    } else {
        expr.to_string()
    }
}

/// Data errors quote the offending value in their message (`invalid input syntax for type integer: "…"`), and errors
/// end up in logs and dead letters. Everything from the first to the last double quote is replaced, except names of
/// schema objects the server reported separately. Over-redacting is acceptable; a value may contain quotes itself.
fn redact_values(message: &str, names: &[&str]) -> String {
    let mut m = message.to_string();
    for (i, n) in names.iter().enumerate() {
        m = m.replace(&format!("\"{n}\""), &format!("\u{1}{i}\u{1}"));
    }
    if let (Some(a), Some(z)) = (m.find('"'), m.rfind('"')) {
        m.replace_range(a..=z, "\"…\"");
    }
    for (i, n) in names.iter().enumerate() {
        m = m.replace(&format!("\u{1}{i}\u{1}"), &format!("\"{n}\""));
    }
    m
}

#[test]
fn data_error_values_are_redacted_but_object_names_kept() {
    let r = |m: &str, n: &[&str]| redact_values(m, n);
    assert_eq!(
        r(r#"invalid input syntax for type integer: "s3cret""#, &[]),
        r#"invalid input syntax for type integer: "…""#
    );
    assert_eq!(
        r(r#"value "a"b"c" is out of range"#, &[]),
        r#"value "…" is out of range"#
    );
    let m = r#"new row for relation "orders" violates check constraint "orders_total_check""#;
    assert_eq!(r(m, &["orders", "orders_total_check"]), m);
    assert_eq!(
        r("value too long for type character varying(5)", &[]),
        "value too long for type character varying(5)"
    );
}

#[cfg(test)]
mod tests;
