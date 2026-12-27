//! Reconciliation: an independent, key-ordered comparison of source and destination contents
//! (docs/reconciliation.md). Both sides are paged through `scan` and merged in canonical key order; memory use is
//! bounded by the page size. A side that returns keys out of canonical order is an error, never a silent mismatch.

use crate::connector::StreamBinding;
use crate::model::{Key, Record};
use crate::transform::Transform;
use crate::{Error, Result};
use std::cmp::Ordering;
use std::collections::VecDeque;

type Fetch<'a> = Box<dyn FnMut(Option<&Key>, usize) -> Result<Vec<Record>> + 'a>;

/// Paged, order-checked reader over one side.
pub struct OrderedScan<'a> {
    fetch: Fetch<'a>,
    binding: &'a StreamBinding,
    page: usize,
    buf: VecDeque<Record>,
    last: Option<Key>,
    done: bool,
    side: &'static str,
}

impl<'a> OrderedScan<'a> {
    pub fn new(
        side: &'static str,
        binding: &'a StreamBinding,
        page: usize,
        after: Option<Key>,
        fetch: impl FnMut(Option<&Key>, usize) -> Result<Vec<Record>> + 'a,
    ) -> Self {
        OrderedScan {
            fetch: Box::new(fetch),
            binding,
            page: page.max(1),
            buf: VecDeque::new(),
            last: after,
            done: false,
            side,
        }
    }

    pub fn peek(&mut self) -> Result<Option<&Record>> {
        if self.buf.is_empty() && !self.done {
            let rows = (self.fetch)(self.last.as_ref(), self.page)?;
            if rows.len() < self.page {
                self.done = true;
            }
            let mut prev = self.last.clone();
            for r in &rows {
                let k = r.key(&self.binding.schema);
                if let Some(p) = &prev
                    && p.cmp_canonical(&k) != Ordering::Less
                {
                    return Err(Error::internal(format!(
                        "{} scan of {} returned keys out of canonical order",
                        self.side,
                        self.binding.scope()
                    ))
                    .with_hint(
                        "the connector's key ordering differs from SyncForge's (text keys must sort bytewise)",
                    ));
                }
                prev = Some(k);
            }
            if let Some(r) = rows.last() {
                self.last = Some(r.key(&self.binding.schema));
            }
            self.buf.extend(rows);
        }
        Ok(self.buf.front())
    }

    pub fn next_record(&mut self) -> Result<Option<Record>> {
        self.peek()?;
        Ok(self.buf.pop_front())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Diff {
    MissingInDestination,
    ExtraInDestination,
    Different,
}

impl Diff {
    pub fn as_str(self) -> &'static str {
        match self {
            Diff::MissingInDestination => "missing_in_destination",
            Diff::ExtraInDestination => "extra_in_destination",
            Diff::Different => "different",
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize)]
#[non_exhaustive]
pub struct StreamReport {
    pub stream: String,
    pub source_rows: u64,
    pub destination_rows: u64,
    pub matching: u64,
    pub missing_in_destination: u64,
    pub extra_in_destination: u64,
    pub different: u64,
    /// Up to `sample_limit` differing keys as JSON, for the operator (never logged or stored).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub samples: Vec<(String, String)>,
}

impl StreamReport {
    pub fn is_consistent(&self) -> bool {
        self.missing_in_destination == 0 && self.extra_in_destination == 0 && self.different == 0
    }
}

/// Merges both sides in key order, calling `on_diff` for every discrepancy. Source rows go through the stream's
/// `transform` first: rows its filter rejects are not expected at the destination.
pub fn compare(
    source: &mut OrderedScan<'_>,
    destination: &mut OrderedScan<'_>,
    binding: &StreamBinding,
    transform: &Transform,
    mut on_diff: impl FnMut(Diff, &Key) -> Result<()>,
) -> Result<StreamReport> {
    let mut rep = StreamReport {
        stream: binding.scope().to_string(),
        ..Default::default()
    };
    loop {
        while source.peek()?.is_some_and(|r| !transform.keep(r)) {
            source.next_record()?;
        }
        let s_key = source.peek()?.map(|r| r.key(&binding.schema));
        let d_key = destination.peek()?.map(|r| r.key(&binding.schema));
        let ord = match (&s_key, &d_key) {
            (None, None) => break,
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (Some(a), Some(b)) => a.cmp_canonical(b),
        };
        match ord {
            Ordering::Less => {
                source.next_record()?;
                rep.source_rows += 1;
                rep.missing_in_destination += 1;
                on_diff(Diff::MissingInDestination, s_key.as_ref().unwrap())?;
            }
            Ordering::Greater => {
                destination.next_record()?;
                rep.destination_rows += 1;
                rep.extra_in_destination += 1;
                on_diff(Diff::ExtraInDestination, d_key.as_ref().unwrap())?;
            }
            Ordering::Equal => {
                let s = transform.record(source.next_record()?.unwrap());
                let d = destination.next_record()?.unwrap();
                rep.source_rows += 1;
                rep.destination_rows += 1;
                if s.content_hash() == d.content_hash() {
                    rep.matching += 1;
                } else {
                    rep.different += 1;
                    on_diff(Diff::Different, s_key.as_ref().unwrap())?;
                }
            }
        }
    }
    Ok(rep)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::StreamConfig;
    use crate::model::{Column, LogicalType, Schema, Value};
    use proptest::prelude::*;
    use std::collections::BTreeMap;

    fn binding() -> StreamBinding {
        StreamBinding {
            index: 0,
            config: StreamConfig {
                source: "t".into(),
                destination: "t".into(),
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
                columns: vec![
                    Column {
                        name: "id".into(),
                        ty: LogicalType::Int,
                        nullable: false,
                        native_type: "int".into(),
                    },
                    Column {
                        name: "v".into(),
                        ty: LogicalType::Text,
                        nullable: true,
                        native_type: "text".into(),
                    },
                ],
                key: vec![0],
            },
        }
    }

    fn pager(rows: &BTreeMap<i64, String>) -> impl FnMut(Option<&Key>, usize) -> Result<Vec<Record>> + '_ {
        move |after, limit| {
            let lo = match after {
                Some(Key(v)) => match v[0] {
                    Value::Int(i) => i + 1,
                    _ => unreachable!(),
                },
                None => i64::MIN,
            };
            Ok(rows
                .range(lo..)
                .take(limit)
                .map(|(k, v)| Record {
                    values: vec![Value::Int(*k), Value::Text(v.clone())],
                })
                .collect())
        }
    }

    proptest! {
        // The merge must agree with a naive set comparison for any data and any page size.
        #[test]
        fn merge_matches_naive_diff(
            src in proptest::collection::btree_map(-50i64..50, "[ab]", 0..40),
            dst in proptest::collection::btree_map(-50i64..50, "[ab]", 0..40),
            page in 1usize..7,
        ) {
            let b = binding();
            let mut s = OrderedScan::new("source", &b, page, None, pager(&src));
            let mut d = OrderedScan::new("destination", &b, page, None, pager(&dst));
            let rep = compare(&mut s, &mut d, &b, &Transform::default(), |_, _| Ok(())).unwrap();
            let missing = src.keys().filter(|k| !dst.contains_key(k)).count() as u64;
            let extra = dst.keys().filter(|k| !src.contains_key(k)).count() as u64;
            let diff = src.iter().filter(|(k, v)| dst.get(k).is_some_and(|w| w != *v)).count() as u64;
            prop_assert_eq!(rep.missing_in_destination, missing);
            prop_assert_eq!(rep.extra_in_destination, extra);
            prop_assert_eq!(rep.different, diff);
            prop_assert_eq!(rep.source_rows, src.len() as u64);
            prop_assert_eq!(rep.destination_rows, dst.len() as u64);
        }
    }

    #[test]
    fn out_of_order_scan_is_an_error() {
        let b = binding();
        let mut bad = OrderedScan::new("source", &b, 10, None, |_, _| {
            Ok(vec![
                Record {
                    values: vec![Value::Int(2), Value::Null],
                },
                Record {
                    values: vec![Value::Int(1), Value::Null],
                },
            ])
        });
        assert!(bad.peek().is_err());
    }
}
