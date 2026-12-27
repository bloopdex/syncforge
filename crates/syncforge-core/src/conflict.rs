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

/// Whether `b`'s destination must track rows and check changes against them.
pub fn detects(b: &StreamBinding) -> bool {
    b.config.on_conflict != OnConflict::Overwrite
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
}
