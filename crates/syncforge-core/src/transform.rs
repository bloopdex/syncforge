//! Per-stream transforms applied between the source and the destination (docs/configuration.md, `transform:`):
//! row filters, column masks and column renames. Transforms are deterministic functions of one source row, so
//! replays, crash recovery and reconciliation see exactly what a run writes.

use crate::config::{Mask, PipelineConfig, Test, TransformConfig};
use crate::connector::StreamBinding;
use crate::model::{Change, Column, LogicalType, Op, Record, Schema, Value};
use crate::secret::Secret;
use crate::{Error, Result};

/// A stream's compiled transform. Column indexes refer to the source schema, which the destination schema keeps
/// position for position (renames change names only).
#[derive(Debug, Clone, Default)]
pub struct Transform {
    filter: Vec<(usize, Test)>,
    masks: Vec<(usize, Mask)>,
    key: Option<[u8; 32]>,
}

impl Transform {
    /// Compiles `t` against the discovered source schema and returns it with the destination schema.
    pub fn compile(
        t: &TransformConfig,
        stream: &str,
        source: &Schema,
        mask_key: Option<&Secret>,
    ) -> Result<(Transform, Schema)> {
        let col = |what: &str, name: &str| {
            source.index_of(name).ok_or_else(|| {
                Error::config(format!(
                    "stream {stream}: transform.{what} names column {name}, which is not synchronized"
                ))
                .with_hint("list it under `columns:` or check its spelling")
            })
        };
        let mut out = Transform::default();
        let mut schema = source.clone();
        for c in &t.filter {
            out.filter.push((col("filter", &c.column)?, c.test.clone()));
        }
        for (name, mask) in &t.mask {
            let i = col("mask", name)?;
            if source.key.contains(&i) {
                return Err(Error::config(format!(
                    "stream {stream}: transform.mask.{name}: key columns cannot be masked"
                ))
                .with_hint("a masked key would no longer identify or order rows; mask a non-key column"));
            }
            let c = &mut schema.columns[i];
            match mask {
                Mask::Hash => {
                    c.ty = LogicalType::Text;
                    c.native_type = "text".into();
                }
                Mask::Redact => c.nullable = true,
            }
            out.masks.push((i, *mask));
        }
        if out.masks.iter().any(|(_, m)| *m == Mask::Hash) {
            let secret = mask_key.ok_or_else(|| {
                Error::config(format!(
                    "stream {stream}: transform.mask uses hash, which needs mask_key_env or mask_key_file"
                ))
            })?;
            out.key = Some(blake3::derive_key(
                "syncforge 2026 column mask",
                secret.expose().as_bytes(),
            ));
        }
        for (from, to) in &t.rename {
            let i = col("rename", from)?;
            schema.columns[i].name = to.clone();
        }
        let mut seen = std::collections::HashSet::new();
        if let Some(Column { name, .. }) = schema.columns.iter().find(|c| !seen.insert(c.name.as_str())) {
            return Err(Error::config(format!(
                "stream {stream}: transform.rename produces column {name} twice"
            )));
        }
        Ok((out, schema))
    }

    /// An irreversible identifier of the hash-mask key, so a changed key is detected like a changed transform.
    pub fn key_id(&self) -> Option<String> {
        self.key.map(|k| blake3::hash(&k).to_hex()[..16].to_string())
    }

    pub fn is_identity(&self) -> bool {
        self.filter.is_empty() && self.masks.is_empty()
    }

    /// Whether a source row passes the filter.
    pub fn keep(&self, r: &Record) -> bool {
        self.filter.iter().all(|(i, test)| {
            let text = r.values[*i].to_text();
            match test {
                Test::In(vals) => text.is_some_and(|t| vals.contains(&t)),
                Test::NotIn(vals) => text.is_some_and(|t| !vals.contains(&t)),
                Test::IsNull(want) => text.is_none() == *want,
            }
        })
    }

    /// The destination form of a source row (masks applied).
    pub fn record(&self, mut r: Record) -> Record {
        for (i, mask) in &self.masks {
            let v = &mut r.values[*i];
            *v = match (mask, &v) {
                (_, Value::Null) | (Mask::Redact, _) => Value::Null,
                (Mask::Hash, v) => {
                    let mut buf = Vec::new();
                    v.encode_canonical(&mut buf);
                    let key = self.key.as_ref().expect("hash masks are compiled with a key");
                    Value::Text(blake3::keyed_hash(key, &buf).to_hex().to_string())
                }
            };
        }
        r
    }

    /// The destination form of a change: an upsert of a row the filter rejects becomes a delete of its key, so a
    /// row that stops matching leaves the destination. Deletes carry only the key, which transforms never change.
    pub fn change(&self, c: &Change) -> Change {
        match c.op {
            Op::Upsert if !self.keep(&c.record) => Change {
                op: Op::Delete,
                ..c.clone()
            },
            Op::Upsert => Change {
                record: self.record(c.record.clone()),
                ..c.clone()
            },
            Op::Delete => c.clone(),
        }
    }
}

/// The transforms of a pipeline's streams and the bindings the destination sees, aligned with `bindings`.
pub fn outputs(p: &PipelineConfig, bindings: &[StreamBinding]) -> Result<(Vec<Transform>, Vec<StreamBinding>)> {
    let key = match &p.mask_key {
        Some(r)
            if bindings
                .iter()
                .any(|b| b.config.transform.mask.iter().any(|(_, m)| *m == Mask::Hash)) =>
        {
            Some(r.resolve()?)
        }
        _ => None,
    };
    let mut transforms = Vec::new();
    let mut dest = Vec::new();
    for b in bindings {
        let (t, schema) = Transform::compile(&b.config.transform, b.scope(), &b.schema, key.as_ref())?;
        transforms.push(t);
        dest.push(StreamBinding { schema, ..b.clone() });
    }
    Ok((transforms, dest))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema() -> Schema {
        let col = |name: &str, ty| Column {
            name: name.into(),
            ty,
            nullable: true,
            native_type: String::new(),
        };
        Schema {
            columns: vec![
                col("id", LogicalType::Int),
                col("region", LogicalType::Text),
                col("email", LogicalType::Text),
            ],
            key: vec![0],
        }
    }

    fn row(id: i64, region: Option<&str>, email: &str) -> Record {
        Record {
            values: vec![
                Value::Int(id),
                region.map_or(Value::Null, |r| Value::Text(r.into())),
                Value::Text(email.into()),
            ],
        }
    }

    fn cfg() -> TransformConfig {
        TransformConfig {
            rename: vec![("email".into(), "email_hash".into())],
            mask: vec![("email".into(), Mask::Hash)],
            filter: vec![crate::config::Condition {
                column: "region".into(),
                test: Test::In(vec!["eu".into()]),
            }],
        }
    }

    #[test]
    fn filters_masks_and_renames() {
        let key = Secret::new("k1");
        let (t, dest) = Transform::compile(&cfg(), "s", &schema(), Some(&key)).unwrap();
        assert_eq!(dest.columns[2].name, "email_hash");
        assert_eq!(dest.columns[2].ty, LogicalType::Text);
        let up = |r| Change {
            stream: 0,
            op: Op::Upsert,
            record: r,
        };
        let kept = t.change(&up(row(1, Some("eu"), "a@x")));
        assert_eq!(kept.op, Op::Upsert);
        let Value::Text(h) = &kept.record.values[2] else {
            panic!()
        };
        assert_eq!(h.len(), 64);
        // Deterministic per key, different across keys, never the clear value.
        assert_eq!(t.change(&up(row(1, Some("eu"), "a@x"))), kept);
        let (t2, _) = Transform::compile(&cfg(), "s", &schema(), Some(&Secret::new("k2"))).unwrap();
        assert_ne!(t2.change(&up(row(1, Some("eu"), "a@x"))).record, kept.record);
        // A row that does not match (or whose filter column is NULL) becomes a delete of its key.
        assert_eq!(t.change(&up(row(2, Some("us"), "b@x"))).op, Op::Delete);
        assert_eq!(t.change(&up(row(3, None, "c@x"))).op, Op::Delete);
    }

    #[test]
    fn refuses_what_it_cannot_do_faithfully() {
        let mut c = cfg();
        c.mask = vec![("id".into(), Mask::Redact)];
        assert!(
            Transform::compile(&c, "s", &schema(), None)
                .unwrap_err()
                .message
                .contains("key columns")
        );
        assert!(
            Transform::compile(&cfg(), "s", &schema(), None)
                .unwrap_err()
                .message
                .contains("mask_key")
        );
        let mut c = cfg();
        c.mask.clear();
        c.rename = vec![("email".into(), "region".into())];
        assert!(
            Transform::compile(&c, "s", &schema(), None)
                .unwrap_err()
                .message
                .contains("twice")
        );
        c.rename = vec![("phone".into(), "p".into())];
        assert!(
            Transform::compile(&c, "s", &schema(), None)
                .unwrap_err()
                .message
                .contains("not synchronized")
        );
    }
}
