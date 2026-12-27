//! Conflict detection (ADR-009): a destination that tracks the hash of every row SyncForge last wrote can tell
//! whether a row was changed by someone else since. Destinations call [`check`] inside the batch's transaction,
//! with the current row read under lock, and persist the returned [`Track`] with the data.

use crate::config::OnConflict;
use crate::connector::StreamBinding;
use crate::model::{Change, Op, Record};
use crate::{Error, ErrorKind, Result};

/// What to record for the row after the change is applied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Track {
    /// The hash of the row as written.
    Set(String),
    /// The row is gone.
    Remove,
}

/// The bookkeeping hash of a destination-side row.
pub fn row_hash(r: &Record) -> String {
    blake3::Hash::from(r.content_hash()).to_hex().to_string()
}

/// Whether `b`'s destination must track row hashes and check changes against them (ADR-009).
pub fn detects(b: &StreamBinding) -> bool {
    matches!(b.config.on_conflict, OnConflict::Fail | OnConflict::DeadLetter)
}

/// Whether `b` resolves conflicts by commit time (`on_conflict: latest`, ADR-011).
pub fn latest(b: &StreamBinding) -> bool {
    b.config.on_conflict == OnConflict::Latest
}

/// Who last wrote a destination row, for [`latest_applies`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Writer {
    /// This pipeline (its replication origin, or earlier in the same batch).
    Us,
    /// Anyone else, committed at this time in microseconds since the Unix epoch (`None`: unknown, so oldest).
    Other(Option<i64>),
}

/// Whether change `c` is applied under `on_conflict: latest`, given the destination row and its last writer
/// (ADR-011). Both directions of a bidirectional pair reach the same verdict, so they converge:
/// - a delete always applies (there are no tombstones, so a delete must win to converge);
/// - a change to a row this pipeline wrote last applies (the source's log is ordered);
/// - otherwise the later commit wins, and an exact tie goes to the greater row hash;
/// - an update of a row that is gone does not apply: the row was deleted here, and that delete wins;
/// - snapshot rows (no origin) only fill in rows that are missing, so pairing never overwrites a row.
pub fn latest_applies(current: Option<(&Record, Writer)>, c: &Change) -> bool {
    match (c.op, current, c.origin) {
        (Op::Delete, _, _) => true,
        (Op::Upsert, None, o) => o.is_none_or(|o| o.inserted),
        (Op::Upsert, Some((_, Writer::Us)), _) => true,
        (Op::Upsert, Some(_), None) => false,
        (Op::Upsert, Some((row, Writer::Other(at))), Some(o)) => match at {
            None => true,
            Some(at) => o.committed_us > at || (o.committed_us == at && row_hash(&c.record) > row_hash(row)),
        },
    }
}

/// Decides whether `c` may be applied, given the hash stored when SyncForge last wrote the row (`stored`) and the
/// row as it is now (`current`). See the verdict table in ADR-009.
pub fn check(b: &StreamBinding, stored: Option<&str>, current: Option<&Record>, c: &Change) -> Result<Track> {
    let track = match c.op {
        Op::Upsert => Track::Set(row_hash(&c.record)),
        Op::Delete => Track::Remove,
    };
    let Some(stored) = stored else {
        // Never written by SyncForge (or forgotten by a resync): adopted.
        return Ok(track);
    };
    let reason = match (current, &track) {
        (None, Track::Remove) => return Ok(track),
        (None, Track::Set(_)) => "was deleted in the destination",
        (Some(d), _) => {
            let now = row_hash(d);
            if now == stored || track == Track::Set(now) {
                return Ok(track);
            }
            "was changed in the destination"
        }
    };
    Err(Error::new(
        ErrorKind::Conflict,
        format!(
            "stream {}: row {} {reason} since SyncForge last wrote it",
            b.scope(),
            c.record.key(&b.schema).display_safe()
        ),
    )
    .with_hint(
        "revert the destination edit, set on_conflict: dead_letter to skip such rows, or run with --resync to \
         overwrite every row (docs/configuration.md)",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{Column, LogicalType, Schema, Value};

    fn binding() -> StreamBinding {
        let col = |name: &str| Column {
            name: name.into(),
            ty: LogicalType::Int,
            nullable: true,
            native_type: String::new(),
        };
        StreamBinding {
            index: 0,
            config: crate::config::StreamConfig {
                source: "t".into(),
                destination: "t".into(),
                key: None,
                columns: None,
                cursor: None,
                lookback: None,
                delete_missing: false,
                soft_delete_column: None,
                transform: Default::default(),
                on_conflict: OnConflict::Fail,
            },
            schema: Schema {
                columns: vec![col("id"), col("v")],
                key: vec![0],
            },
        }
    }

    fn row(v: i64) -> Record {
        Record {
            values: vec![Value::Int(1), Value::Int(v)],
        }
    }

    fn change(op: Op, v: i64) -> Change {
        Change {
            stream: 0,
            op,
            record: row(v),
            origin: None,
        }
    }

    #[test]
    fn verdicts_follow_the_adr_table() {
        let b = binding();
        let h = |v| row_hash(&row(v));
        let ok = |stored: Option<String>, current: Option<i64>, op, v| {
            check(&b, stored.as_deref(), current.map(row).as_ref(), &change(op, v))
        };
        // Untracked rows are adopted, present or not.
        assert_eq!(ok(None, None, Op::Upsert, 2).unwrap(), Track::Set(h(2)));
        assert_eq!(ok(None, Some(9), Op::Upsert, 2).unwrap(), Track::Set(h(2)));
        assert_eq!(ok(None, Some(9), Op::Delete, 2).unwrap(), Track::Remove);
        // Unchanged since written.
        assert_eq!(ok(Some(h(1)), Some(1), Op::Upsert, 2).unwrap(), Track::Set(h(2)));
        assert_eq!(ok(Some(h(1)), Some(1), Op::Delete, 1).unwrap(), Track::Remove);
        // Deleted in the destination: a delete agrees, an upsert conflicts.
        assert_eq!(ok(Some(h(1)), None, Op::Delete, 1).unwrap(), Track::Remove);
        let e = ok(Some(h(1)), None, Op::Upsert, 2).unwrap_err();
        assert_eq!(e.kind, ErrorKind::Conflict);
        assert!(e.message.contains("deleted in the destination"), "{}", e.message);
        // Changed in the destination: conflicts unless the change already matches it.
        let e = ok(Some(h(1)), Some(5), Op::Upsert, 2).unwrap_err();
        assert!(e.message.contains("changed in the destination") && !e.message.contains('5'));
        assert_eq!(ok(Some(h(1)), Some(5), Op::Upsert, 5).unwrap(), Track::Set(h(5)));
        assert_eq!(
            ok(Some(h(1)), Some(5), Op::Delete, 1).unwrap_err().kind,
            ErrorKind::Conflict
        );
    }

    /// Two databases holding one row write it concurrently (or not at all), each ships its change to the other,
    /// and each applies what `latest_applies` lets through: for every combination they end with the same row.
    #[test]
    fn latest_converges_for_every_pair_of_concurrent_writes() {
        use crate::model::Origin;
        #[derive(Clone, Copy, Debug)]
        enum W {
            Nothing,
            Write(i64, i64),
            Delete(i64),
        }
        type Side = Option<(Record, Writer)>;
        fn local(side: &mut Side, w: W) -> Option<Change> {
            let at = |t, inserted| Origin {
                committed_us: t,
                inserted,
            };
            match w {
                W::Nothing => None,
                W::Write(v, t) => {
                    let inserted = side.is_none();
                    *side = Some((row(v), Writer::Other(Some(t))));
                    Some(change(Op::Upsert, v).with_origin(at(t, inserted)))
                }
                W::Delete(t) => side.take().map(|_| change(Op::Delete, 0).with_origin(at(t, false))),
            }
        }
        fn receive(side: &mut Side, c: Option<Change>) {
            if let Some(c) = c
                && latest_applies(side.as_ref().map(|(r, w)| (r, *w)), &c)
            {
                *side = (c.op == Op::Upsert).then(|| (c.record.clone(), Writer::Us));
            }
        }
        let writes = |v| [W::Nothing, W::Write(v, 1), W::Write(v, 2), W::Delete(1), W::Delete(2)];
        // The row starts written at A and copied to B, or absent on both.
        for start in [Some(7), None] {
            for wa in writes(10) {
                for wb in writes(20) {
                    let mut a: Side = start.map(|v| (row(v), Writer::Other(Some(0))));
                    let mut b: Side = start.map(|v| (row(v), Writer::Us));
                    let (ca, cb) = (local(&mut a, wa), local(&mut b, wb));
                    receive(&mut b, ca);
                    receive(&mut a, cb);
                    let rows = |s: &Side| s.as_ref().map(|(r, _)| r.clone());
                    assert_eq!(rows(&a), rows(&b), "start {start:?}, A {wa:?}, B {wb:?}");
                }
            }
        }
    }

    #[test]
    fn latest_verdicts() {
        use crate::model::Origin;
        let at = |t, inserted| {
            Some(Origin {
                committed_us: t,
                inserted,
            })
        };
        let c = |op, v, o: Option<Origin>| Change {
            origin: o,
            ..change(op, v)
        };
        let r = row(1);
        // Snapshot rows fill gaps only, except rows this pipeline wrote.
        assert!(latest_applies(None, &c(Op::Upsert, 2, None)));
        assert!(!latest_applies(
            Some((&r, Writer::Other(Some(5)))),
            &c(Op::Upsert, 2, None)
        ));
        assert!(latest_applies(Some((&r, Writer::Us)), &c(Op::Upsert, 2, None)));
        // An update of a row deleted here loses to the delete; an insert of a new row applies.
        assert!(!latest_applies(None, &c(Op::Upsert, 2, at(9, false))));
        assert!(latest_applies(None, &c(Op::Upsert, 2, at(9, true))));
        // Later commit wins; unknown local time counts as oldest; deletes always apply.
        assert!(latest_applies(
            Some((&r, Writer::Other(Some(5)))),
            &c(Op::Upsert, 2, at(6, false))
        ));
        assert!(!latest_applies(
            Some((&r, Writer::Other(Some(5)))),
            &c(Op::Upsert, 2, at(4, false))
        ));
        assert!(latest_applies(
            Some((&r, Writer::Other(None))),
            &c(Op::Upsert, 2, at(4, false))
        ));
        assert!(latest_applies(
            Some((&r, Writer::Other(Some(9)))),
            &c(Op::Delete, 1, at(1, false))
        ));
    }

    /// The boundary of the guarantee above (ADR-011): with up to two writes per side before the exchange, the
    /// sides diverge only when one side both deleted the key and wrote it (in either order). Without tombstones
    /// for local deletes, no rule can tell "deleted here" from "never here" in those cases.
    #[test]
    fn latest_diverges_only_when_a_side_deletes_and_writes_the_same_key() {
        use crate::model::Origin;
        #[derive(Clone, Copy, Debug, PartialEq)]
        enum W {
            Write,
            Delete,
        }
        type Side = Option<(Record, Writer)>;
        fn local(side: &mut Side, ops: &[(W, i64, i64)]) -> Vec<Change> {
            let mut out = Vec::new();
            for &(w, t, v) in ops {
                let at = |inserted| Origin {
                    committed_us: t,
                    inserted,
                };
                match w {
                    W::Write => {
                        let inserted = side.is_none();
                        *side = Some((row(v), Writer::Other(Some(t))));
                        out.push(change(Op::Upsert, v).with_origin(at(inserted)));
                    }
                    W::Delete => {
                        if side.take().is_some() {
                            out.push(change(Op::Delete, 0).with_origin(at(false)));
                        }
                    }
                }
            }
            out
        }
        fn receive(side: &mut Side, changes: Vec<Change>) {
            for c in changes {
                if latest_applies(side.as_ref().map(|(r, w)| (r, *w)), &c) {
                    *side = (c.op == Op::Upsert).then(|| (c.record.clone(), Writer::Us));
                }
            }
        }
        let mut seqs: Vec<Vec<W>> = vec![vec![]];
        for a in [W::Write, W::Delete] {
            seqs.push(vec![a]);
            for b in [W::Write, W::Delete] {
                seqs.push(vec![a, b]);
            }
        }
        let (mut cases, mut diverged) = (0, 0);
        for start in [Some(7), None] {
            for sa in &seqs {
                for sb in &seqs {
                    // Every interleaving of the two sides' commit times.
                    let n = sa.len() + sb.len();
                    for mask in (0u32..1 << n).filter(|m| m.count_ones() as usize == sa.len()) {
                        let times = |mine: bool| (1..=n as i64).filter(move |t| (mask >> (t - 1) & 1 == 1) == mine);
                        let ops = |s: &[W], mine, base| -> Vec<(W, i64, i64)> {
                            s.iter().zip(times(mine)).map(|(w, t)| (*w, t, base + t)).collect()
                        };
                        let (oa, ob) = (ops(sa, true, 10), ops(sb, false, 20));
                        let mut a: Side = start.map(|v| (row(v), Writer::Other(Some(0))));
                        let mut b: Side = start.map(|v| (row(v), Writer::Us));
                        let (ca, cb) = (local(&mut a, &oa), local(&mut b, &ob));
                        receive(&mut b, ca);
                        receive(&mut a, cb);
                        cases += 1;
                        if a.map(|(r, _)| r) != b.map(|(r, _)| r) {
                            diverged += 1;
                            let deletes_and_writes = |s: &[W]| s.contains(&W::Delete) && s.contains(&W::Write);
                            assert!(
                                deletes_and_writes(sa) || deletes_and_writes(sb),
                                "unexpected divergence: start {start:?}, A {oa:?}, B {ob:?}"
                            );
                        }
                    }
                }
            }
        }
        // The boundary is real (not vacuous), and most interleavings still converge.
        assert!(diverged > 0 && diverged * 3 < cases, "{diverged} of {cases}");
    }
}
