//! SyncForge core: the canonical model, the connector contract, the checkpoint protocol and the engine.
//! This crate has no database dependency; connectors live in their own crates (docs/architecture.md §2).

pub mod config;
pub mod connector;
pub mod engine;
mod error;
pub mod failpoint;
pub mod log;
pub mod model;
pub mod reconcile;
pub mod secret;
pub mod state;

pub use error::{Error, ErrorKind, Result};

use model::{Change, Op, Schema};
use std::collections::HashSet;

/// Splits a batch into consecutive segments that each have one operation and no repeated key, so a destination
/// can apply each segment as one set-based statement and still honor the batch's order.
pub fn segments<'a>(changes: &'a [Change], schema: &Schema) -> Vec<(Op, &'a [Change])> {
    let mut out = Vec::new();
    let mut start = 0;
    let mut keys = HashSet::new();
    for (i, c) in changes.iter().enumerate() {
        let k = c.record.key(schema).hash_hex();
        if i > start && (c.op != changes[start].op || keys.contains(&k)) {
            out.push((changes[start].op, &changes[start..i]));
            start = i;
            keys.clear();
        }
        keys.insert(k);
    }
    if start < changes.len() {
        out.push((changes[start].op, &changes[start..]));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use model::{Column, LogicalType, Record, Value};

    #[test]
    fn segments_split_on_op_change_and_repeated_key() {
        let schema = Schema {
            columns: vec![Column {
                name: "id".into(),
                ty: LogicalType::Int,
                nullable: false,
                native_type: "int".into(),
            }],
            key: vec![0],
        };
        let c = |op, id| Change {
            stream: 0,
            op,
            record: Record {
                values: vec![Value::Int(id)],
            },
        };
        let batch = vec![
            c(Op::Upsert, 1),
            c(Op::Upsert, 2),
            c(Op::Upsert, 1),
            c(Op::Delete, 2),
            c(Op::Delete, 3),
        ];
        let segs: Vec<_> = segments(&batch, &schema).iter().map(|(op, s)| (*op, s.len())).collect();
        assert_eq!(segs, vec![(Op::Upsert, 2), (Op::Upsert, 1), (Op::Delete, 2)]);
        assert!(segments(&[], &schema).is_empty());
    }
}
