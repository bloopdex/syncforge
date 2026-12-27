//! SyncForge core: the canonical model, the connector contract, the checkpoint protocol and the engine.
//! This crate has no database dependency; connectors live in their own crates (docs/architecture.md §2).

pub mod config;
pub mod conflict;
pub mod connector;
pub mod contract;
pub mod engine;
mod error;
pub mod failpoint;
pub mod log;
pub mod model;
pub mod reconcile;
pub mod secret;
pub mod state;
pub mod transform;

pub use error::{Error, ErrorKind, Result};

use connector::StreamBinding;
use model::{Change, Op};
use std::collections::HashSet;

/// Splits a batch into consecutive segments that each have one stream, one operation and no repeated key, so a
/// destination can apply each segment as one set-based statement and still honor the batch's order.
/// `Change::stream` indexes `bindings`; every segment is `(stream, op, changes)`.
pub fn segments<'a>(changes: &'a [Change], bindings: &[StreamBinding]) -> Vec<(usize, Op, &'a [Change])> {
    let mut out = Vec::new();
    let mut start = 0;
    let mut keys = HashSet::new();
    for (i, c) in changes.iter().enumerate() {
        let k = c.record.key(&bindings[c.stream].schema).hash_hex();
        let first = &changes[start];
        if i > start && (c.stream != first.stream || c.op != first.op || keys.contains(&k)) {
            out.push((first.stream, first.op, &changes[start..i]));
            start = i;
            keys.clear();
        }
        keys.insert(k);
    }
    if start < changes.len() {
        out.push((changes[start].stream, changes[start].op, &changes[start..]));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use config::StreamConfig;
    use model::{Column, LogicalType, Record, Schema, Value};

    #[test]
    fn segments_split_on_stream_op_change_and_repeated_key() {
        let binding = |index| StreamBinding {
            index,
            config: StreamConfig {
                source: "t".into(),
                destination: format!("t{index}"),
                key: None,
                columns: None,
                cursor: None,
                lookback: None,
                delete_missing: false,
                soft_delete_column: None,
                transform: Default::default(),
                on_conflict: Default::default(),
            },
            schema: Schema {
                columns: vec![Column {
                    name: "id".into(),
                    ty: LogicalType::Int,
                    nullable: false,
                    native_type: "int".into(),
                }],
                key: vec![0],
            },
        };
        let bindings = [binding(0), binding(1)];
        let c = |stream, op, id| Change {
            stream,
            op,
            record: Record {
                values: vec![Value::Int(id)],
            },
            origin: None,
        };
        let batch = vec![
            c(0, Op::Upsert, 1),
            c(0, Op::Upsert, 2),
            c(0, Op::Upsert, 1),
            c(0, Op::Delete, 2),
            c(0, Op::Delete, 3),
            c(1, Op::Delete, 3),
            c(0, Op::Delete, 4),
        ];
        let segs: Vec<_> = segments(&batch, &bindings)
            .iter()
            .map(|(s, op, c)| (*s, *op, c.len()))
            .collect();
        assert_eq!(
            segs,
            vec![
                (0, Op::Upsert, 2),
                (0, Op::Upsert, 1),
                (0, Op::Delete, 2),
                (1, Op::Delete, 1),
                (0, Op::Delete, 1)
            ]
        );
        assert!(segments(&[], &bindings).is_empty());
    }
}
