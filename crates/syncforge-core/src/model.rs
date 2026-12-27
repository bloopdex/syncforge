//! The canonical synchronization model shared by every connector (docs/architecture.md §3).

use crate::{Error, Result};
use std::cmp::Ordering;

/// Logical column types. Connectors map their native types onto these; unknown types travel as `Other` with
/// their native text form, which is lossless between two instances of the same engine.
#[derive(Debug, Clone, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogicalType {
    Bool,
    Int,
    Float,
    Decimal,
    Text,
    Bytes,
    Date,
    Time,
    Timestamp,
    TimestampTz,
    Uuid,
    Json,
    Other(String),
}

impl LogicalType {
    pub fn name(&self) -> &str {
        match self {
            LogicalType::Bool => "bool",
            LogicalType::Int => "int",
            LogicalType::Float => "float",
            LogicalType::Decimal => "decimal",
            LogicalType::Text => "text",
            LogicalType::Bytes => "bytes",
            LogicalType::Date => "date",
            LogicalType::Time => "time",
            LogicalType::Timestamp => "timestamp",
            LogicalType::TimestampTz => "timestamptz",
            LogicalType::Uuid => "uuid",
            LogicalType::Json => "json",
            LogicalType::Other(n) => n,
        }
    }
}

/// A value in the canonical model. Temporal values are ISO-8601 text in UTC; decimals keep their exact text.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Decimal(String),
    Text(String),
    Bytes(Vec<u8>),
    Date(String),
    Time(String),
    Timestamp(String),
    TimestampTz(String),
    Uuid(String),
    Json(serde_json::Value),
    Other { type_name: String, text: String },
}

impl Value {
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    fn rank(&self) -> u8 {
        match self {
            Value::Null => 0,
            Value::Bool(_) => 1,
            Value::Int(_) => 2,
            Value::Float(_) => 3,
            Value::Decimal(_) => 4,
            Value::Text(_) => 5,
            Value::Bytes(_) => 6,
            Value::Date(_) => 7,
            Value::Time(_) => 8,
            Value::Timestamp(_) => 9,
            Value::TimestampTz(_) => 10,
            Value::Uuid(_) => 11,
            Value::Json(_) => 12,
            Value::Other { .. } => 13,
        }
    }

    /// The text form used when a value must be rendered for a text-typed sink or a log-safe key display.
    pub fn to_text(&self) -> Option<String> {
        Some(match self {
            Value::Null => return None,
            Value::Bool(b) => b.to_string(),
            Value::Int(i) => i.to_string(),
            Value::Float(f) => format_float(*f),
            Value::Decimal(s)
            | Value::Text(s)
            | Value::Date(s)
            | Value::Time(s)
            | Value::Timestamp(s)
            | Value::TimestampTz(s)
            | Value::Uuid(s) => s.clone(),
            Value::Bytes(b) => format!("\\x{}", hex(b)),
            Value::Json(j) => j.to_string(),
            Value::Other { text, .. } => text.clone(),
        })
    }

    /// Canonical byte encoding: equal canonical values encode identically; used for hashing (reconciliation,
    /// idempotency keys). Tag byte + length-prefixed payload, so concatenations are unambiguous.
    pub fn encode_canonical(&self, out: &mut Vec<u8>) {
        out.push(self.rank());
        let mut put = |b: &[u8]| {
            out.extend_from_slice(&(b.len() as u64).to_le_bytes());
            out.extend_from_slice(b);
        };
        match self {
            Value::Null => {}
            Value::Bool(b) => put(&[*b as u8]),
            Value::Int(i) => put(&i.to_le_bytes()),
            // -0.0 and 0.0 are equal values; all NaNs are one value.
            Value::Float(f) => put(&canonical_float_bits(*f).to_le_bytes()),
            Value::Decimal(s) => put(normalize_decimal(s).as_bytes()),
            Value::Json(j) => put(j.to_string().as_bytes()),
            Value::Bytes(b) => put(b),
            Value::Other { type_name, text } => {
                put(type_name.as_bytes());
                put(text.as_bytes());
            }
            Value::Text(s)
            | Value::Date(s)
            | Value::Time(s)
            | Value::Timestamp(s)
            | Value::TimestampTz(s)
            | Value::Uuid(s) => put(s.as_bytes()),
        }
    }

    /// Converts a value read back from a destination into the logical type of the source column, so that
    /// destination engines with fewer types (SQLite stores booleans as integers) compare equal to the source.
    pub fn coerce_to(self, ty: &LogicalType) -> Result<Value> {
        let mismatch = |v: &Value| Error::invalid(format!("cannot convert a {:?} value to {}", v.rank(), ty.name()));
        Ok(match (ty, self) {
            (_, Value::Null) => Value::Null,
            (LogicalType::Bool, Value::Bool(b)) => Value::Bool(b),
            (LogicalType::Bool, Value::Int(i)) if i == 0 || i == 1 => Value::Bool(i == 1),
            (LogicalType::Int, Value::Int(i)) => Value::Int(i),
            (LogicalType::Float, Value::Float(f)) => Value::Float(f),
            (LogicalType::Float, Value::Int(i)) => Value::Float(i as f64),
            (LogicalType::Float, Value::Text(s)) => {
                Value::Float(parse_float(&s).ok_or_else(|| mismatch(&Value::Text(s)))?)
            }
            (LogicalType::Decimal, Value::Decimal(s) | Value::Text(s)) => Value::Decimal(s),
            (LogicalType::Decimal, Value::Int(i)) => Value::Decimal(i.to_string()),
            (LogicalType::Text, Value::Text(s)) => Value::Text(s),
            (LogicalType::Bytes, Value::Bytes(b)) => Value::Bytes(b),
            (LogicalType::Date, Value::Date(s) | Value::Text(s)) => Value::Date(s),
            (LogicalType::Time, Value::Time(s) | Value::Text(s)) => Value::Time(s),
            (LogicalType::Timestamp, Value::Timestamp(s) | Value::Text(s)) => Value::Timestamp(s),
            (LogicalType::TimestampTz, Value::TimestampTz(s) | Value::Text(s)) => Value::TimestampTz(s),
            (LogicalType::Uuid, Value::Uuid(s) | Value::Text(s)) => Value::Uuid(s.to_ascii_lowercase()),
            (LogicalType::Json, Value::Json(j)) => Value::Json(j),
            (LogicalType::Json, Value::Text(s)) => {
                Value::Json(serde_json::from_str(&s).map_err(|_| Error::invalid("stored JSON text does not parse"))?)
            }
            (LogicalType::Other(t), Value::Other { text, .. } | Value::Text(text)) => Value::Other {
                type_name: t.clone(),
                text,
            },
            (_, v) => return Err(mismatch(&v)),
        })
    }

    /// Total order used for keys: by type rank, then value. Text compares bytewise (PostgreSQL `COLLATE "C"`,
    /// SQLite `BINARY`), decimals numerically, floats by IEEE total order.
    pub fn cmp_canonical(&self, other: &Value) -> Ordering {
        match (self, other) {
            (Value::Bool(a), Value::Bool(b)) => a.cmp(b),
            (Value::Int(a), Value::Int(b)) => a.cmp(b),
            (Value::Float(a), Value::Float(b)) => canonical_float(*a).total_cmp(&canonical_float(*b)),
            (Value::Decimal(a), Value::Decimal(b)) => cmp_decimal(a, b),
            (Value::Bytes(a), Value::Bytes(b)) => a.cmp(b),
            (Value::Json(a), Value::Json(b)) => a.to_string().cmp(&b.to_string()),
            (Value::Other { type_name: ta, text: a }, Value::Other { type_name: tb, text: b }) => {
                ta.cmp(tb).then_with(|| a.cmp(b))
            }
            (a, b) if a.rank() == b.rank() => a.to_text().cmp(&b.to_text()),
            (a, b) => a.rank().cmp(&b.rank()),
        }
    }
}

fn canonical_float(f: f64) -> f64 {
    if f.is_nan() {
        f64::NAN
    } else if f == 0.0 {
        0.0
    } else {
        f
    }
}

fn canonical_float_bits(f: f64) -> u64 {
    canonical_float(f).to_bits()
}

pub fn format_float(f: f64) -> String {
    if f.is_nan() {
        "NaN".into()
    } else if f.is_infinite() {
        if f > 0.0 { "Infinity".into() } else { "-Infinity".into() }
    } else {
        // Rust's shortest round-trip representation.
        format!("{f:?}")
    }
}

pub fn parse_float(s: &str) -> Option<f64> {
    match s {
        "NaN" => Some(f64::NAN),
        "Infinity" => Some(f64::INFINITY),
        "-Infinity" => Some(f64::NEG_INFINITY),
        _ => s.parse().ok(),
    }
}

pub fn hex(b: &[u8]) -> String {
    use std::fmt::Write;
    let mut s = String::with_capacity(b.len() * 2);
    for x in b {
        let _ = write!(s, "{x:02x}");
    }
    s
}

pub fn unhex(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(s.get(i..i + 2)?, 16).ok())
        .collect()
}

/// Splits a decimal string into (negative, integer digits without leading zeros, fraction digits without trailing
/// zeros). Returns `None` for NaN or malformed input.
fn decimal_parts(s: &str) -> Option<(bool, &str, &str)> {
    let (neg, body) = match s.strip_prefix('-') {
        Some(b) => (true, b),
        None => (false, s.strip_prefix('+').unwrap_or(s)),
    };
    let (int, frac) = body.split_once('.').unwrap_or((body, ""));
    if int.is_empty() && frac.is_empty() || !int.bytes().chain(frac.bytes()).all(|b| b.is_ascii_digit()) {
        return None;
    }
    let int = int.trim_start_matches('0');
    let frac = frac.trim_end_matches('0');
    let neg = neg && !(int.is_empty() && frac.is_empty());
    Some((neg, int, frac))
}

/// `1.50` and `1.5` are the same number. NaN and malformed text are kept verbatim.
pub fn normalize_decimal(s: &str) -> String {
    match decimal_parts(s) {
        Some((neg, int, frac)) => {
            let int = if int.is_empty() { "0" } else { int };
            let sign = if neg { "-" } else { "" };
            if frac.is_empty() {
                format!("{sign}{int}")
            } else {
                format!("{sign}{int}.{frac}")
            }
        }
        None => s.to_string(),
    }
}

/// Numeric comparison of decimal strings. NaN sorts above every number (as in PostgreSQL).
pub fn cmp_decimal(a: &str, b: &str) -> Ordering {
    match (decimal_parts(a), decimal_parts(b)) {
        (None, None) => a.cmp(b),
        (None, Some(_)) => Ordering::Greater,
        (Some(_), None) => Ordering::Less,
        (Some((na, ia, fa)), Some((nb, ib, fb))) => {
            if na != nb {
                return if na { Ordering::Less } else { Ordering::Greater };
            }
            let mag = ia
                .len()
                .cmp(&ib.len())
                .then_with(|| ia.cmp(ib))
                .then_with(|| fa.cmp(fb));
            if na { mag.reverse() } else { mag }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Column {
    pub name: String,
    pub ty: LogicalType,
    pub nullable: bool,
    /// The connector's native type name (diagnostics only).
    pub native_type: String,
}

/// The schema of one stream: ordered columns and the key column indexes.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Schema {
    pub columns: Vec<Column>,
    pub key: Vec<usize>,
}

impl Schema {
    pub fn index_of(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.name == name)
    }
    pub fn key_names(&self) -> Vec<&str> {
        self.key.iter().map(|&i| self.columns[i].name.as_str()).collect()
    }
    /// Stable fingerprint of names, types and key; a change means the schema evolved.
    pub fn fingerprint(&self) -> String {
        let mut h = blake3::Hasher::new();
        for c in &self.columns {
            h.update(c.name.as_bytes());
            h.update(&[0]);
            h.update(c.ty.name().as_bytes());
            h.update(&[0]);
        }
        for k in &self.key {
            h.update(&(*k as u64).to_le_bytes());
        }
        h.finalize().to_hex()[..16].to_string()
    }
}

/// The key of a record: the values of the key columns, in key order.
#[derive(Debug, Clone, PartialEq)]
pub struct Key(pub Vec<Value>);

impl Key {
    pub fn cmp_canonical(&self, other: &Key) -> Ordering {
        for (a, b) in self.0.iter().zip(&other.0) {
            match a.cmp_canonical(b) {
                Ordering::Equal => continue,
                o => return o,
            }
        }
        self.0.len().cmp(&other.0.len())
    }
    pub fn hash_hex(&self) -> String {
        let mut buf = Vec::new();
        for v in &self.0 {
            v.encode_canonical(&mut buf);
        }
        blake3::hash(&buf).to_hex().to_string()
    }
    /// JSON array form used inside checkpoints.
    pub fn to_json(&self) -> serde_json::Value {
        serde_json::Value::Array(self.0.iter().map(value_to_json).collect())
    }
    /// Log-safe rendering: the key hash prefix only — key values can be personal data.
    pub fn display_safe(&self) -> String {
        format!("key#{}", &self.hash_hex()[..12])
    }
}

/// A row: values aligned with the stream schema's columns.
#[derive(Debug, Clone, PartialEq)]
pub struct Record {
    pub values: Vec<Value>,
}

impl Record {
    pub fn key(&self, schema: &Schema) -> Key {
        Key(schema.key.iter().map(|&i| self.values[i].clone()).collect())
    }
    pub fn content_hash(&self) -> [u8; 32] {
        let mut buf = Vec::new();
        for v in &self.values {
            v.encode_canonical(&mut buf);
        }
        *blake3::hash(&buf).as_bytes()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Op {
    Upsert,
    Delete,
}

/// Where and when a CDC change was made at the source, for resolving conflicts between two writable databases
/// (`on_conflict: latest`, ADR-011).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Origin {
    /// Commit time of the source transaction, in microseconds since the Unix epoch.
    pub committed_us: i64,
    /// The source inserted the row (or moved it to a new key), rather than updating an existing one.
    pub inserted: bool,
}

impl Origin {
    pub fn new(committed_us: i64, inserted: bool) -> Origin {
        Origin { committed_us, inserted }
    }
}

/// One operation on one record of one stream. For deletes, only the key columns are meaningful. Built with
/// [`Change::upsert`] or [`Change::delete`], so fields can be added without breaking connectors.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Change {
    pub stream: usize,
    pub op: Op,
    pub record: Record,
    /// Set by change-log sources (CDC); `None` for snapshot and polling reads.
    pub origin: Option<Origin>,
}

impl Change {
    pub fn upsert(stream: usize, record: Record) -> Change {
        Change {
            stream,
            op: Op::Upsert,
            record,
            origin: None,
        }
    }
    pub fn delete(stream: usize, record: Record) -> Change {
        Change {
            stream,
            op: Op::Delete,
            record,
            origin: None,
        }
    }
    pub fn with_origin(mut self, origin: Origin) -> Change {
        self.origin = Some(origin);
        self
    }
}

/// Lossless JSON form of a value for checkpoints and JSON-based connectors. Floats travel as strings so NaN
/// and infinities survive; integers as JSON numbers.
pub fn value_to_json(v: &Value) -> serde_json::Value {
    use serde_json::Value as J;
    match v {
        Value::Null => J::Null,
        Value::Bool(b) => J::Bool(*b),
        Value::Int(i) => J::from(*i),
        Value::Json(j) => j.clone(),
        other => J::String(other.to_text().unwrap_or_default()),
    }
}

/// Inverse of [`value_to_json`] given the column's logical type.
pub fn value_from_json(j: &serde_json::Value, ty: &LogicalType) -> Result<Value> {
    use serde_json::Value as J;
    let bad = || Error::state(format!("checkpoint value does not match column type {}", ty.name()));
    Ok(match (ty, j) {
        (_, J::Null) => Value::Null,
        (LogicalType::Bool, J::Bool(b)) => Value::Bool(*b),
        (LogicalType::Int, J::Number(n)) => Value::Int(n.as_i64().ok_or_else(bad)?),
        (LogicalType::Json, j) => Value::Json(j.clone()),
        (ty, J::String(s)) => match ty {
            LogicalType::Float => Value::Float(parse_float(s).ok_or_else(bad)?),
            LogicalType::Decimal => Value::Decimal(s.clone()),
            LogicalType::Text => Value::Text(s.clone()),
            LogicalType::Bytes => Value::Bytes(s.strip_prefix("\\x").and_then(unhex).ok_or_else(bad)?),
            LogicalType::Date => Value::Date(s.clone()),
            LogicalType::Time => Value::Time(s.clone()),
            LogicalType::Timestamp => Value::Timestamp(s.clone()),
            LogicalType::TimestampTz => Value::TimestampTz(s.clone()),
            LogicalType::Uuid => Value::Uuid(s.clone()),
            LogicalType::Other(t) => Value::Other {
                type_name: t.clone(),
                text: s.clone(),
            },
            _ => return Err(bad()),
        },
        _ => return Err(bad()),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn decimals_compare_numerically() {
        assert_eq!(cmp_decimal("1.50", "1.5"), Ordering::Equal);
        assert_eq!(cmp_decimal("10", "9.99"), Ordering::Greater);
        assert_eq!(cmp_decimal("-10", "-9"), Ordering::Less);
        assert_eq!(cmp_decimal("-0.0", "0"), Ordering::Equal);
        assert_eq!(cmp_decimal("NaN", "1e9999"), Ordering::Greater);
        assert_eq!(normalize_decimal("-000.500"), "-0.5");
        assert_eq!(normalize_decimal("-0.000"), "0");
    }

    #[test]
    fn canonical_encoding_identifies_equal_values() {
        let enc = |v: Value| {
            let mut b = Vec::new();
            v.encode_canonical(&mut b);
            b
        };
        assert_eq!(enc(Value::Decimal("1.50".into())), enc(Value::Decimal("1.5".into())));
        assert_eq!(enc(Value::Float(-0.0)), enc(Value::Float(0.0)));
        assert_ne!(enc(Value::Text("1".into())), enc(Value::Int(1)));
        assert_ne!(enc(Value::Null), enc(Value::Text(String::new())));
    }

    #[test]
    fn sqlite_readback_coerces_to_source_types() {
        assert_eq!(Value::Int(1).coerce_to(&LogicalType::Bool).unwrap(), Value::Bool(true));
        assert!(Value::Int(2).coerce_to(&LogicalType::Bool).is_err());
        assert_eq!(
            Value::Text("{\"a\": 1}".into()).coerce_to(&LogicalType::Json).unwrap(),
            Value::Json(serde_json::json!({"a":1}))
        );
    }

    fn arb_value() -> impl Strategy<Value = (Value, LogicalType)> {
        prop_oneof![
            any::<bool>().prop_map(|b| (Value::Bool(b), LogicalType::Bool)),
            any::<i64>().prop_map(|i| (Value::Int(i), LogicalType::Int)),
            any::<f64>().prop_map(|f| (Value::Float(f), LogicalType::Float)),
            "-?[0-9]{1,8}(\\.[0-9]{1,6})?".prop_map(|s| (Value::Decimal(s), LogicalType::Decimal)),
            ".*".prop_map(|s| (Value::Text(s), LogicalType::Text)),
            proptest::collection::vec(any::<u8>(), 0..16).prop_map(|b| (Value::Bytes(b), LogicalType::Bytes)),
            Just((Value::Null, LogicalType::Text)),
        ]
    }

    proptest! {
        // Checkpoints store keys as JSON; the round trip must be exact or a resume could skip or repeat rows.
        #[test]
        fn json_round_trip_is_lossless((v, ty) in arb_value()) {
            let back = value_from_json(&value_to_json(&v), &ty).unwrap();
            prop_assert_eq!(back.cmp_canonical(&v), Ordering::Equal);
            let (mut a, mut b) = (Vec::new(), Vec::new());
            v.encode_canonical(&mut a);
            back.encode_canonical(&mut b);
            prop_assert_eq!(a, b);
        }

        #[test]
        fn decimal_order_is_consistent(a in "-?[0-9]{1,5}(\\.[0-9]{1,4})?", b in "-?[0-9]{1,5}(\\.[0-9]{1,4})?") {
            let fa: f64 = a.parse().unwrap();
            let fb: f64 = b.parse().unwrap();
            // Inputs this short are exact enough in f64 to act as an oracle.
            prop_assert_eq!(cmp_decimal(&a, &b), fa.partial_cmp(&fb).unwrap());
            prop_assert_eq!(cmp_decimal(&a, &b), cmp_decimal(&b, &a).reverse());
        }
    }
}
