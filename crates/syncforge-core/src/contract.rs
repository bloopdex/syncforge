//! The destination contract suite: the promises every [`Destination`] makes to the engine, as executable checks.
//! A connector crate calls [`destination_suite`] from a test with a [`DestinationFixture`] for its system; the
//! built-in PostgreSQL and SQLite destinations run it in CI. Checks panic with a message naming the broken
//! promise.

use crate::config::{OnConflict, StreamConfig};
use crate::connector::{Destination, Position, StreamBinding};
use crate::model::{Change, Column, Key, LogicalType, Op, Record, Schema, Value};
use crate::{ErrorKind, Result};

/// Creates the systems under test. Every table has the contract shape: `id` (64-bit integer, the key),
/// `v` (text, NOT NULL), `w` (text, nullable).
pub trait DestinationFixture {
    /// A new, independent connection to the destination under test.
    fn destination(&mut self) -> Box<dyn Destination>;
    /// Creates table `name` with the contract shape.
    fn create_table(&mut self, name: &str);
    /// An edit made by someone else: sets `v` of row `id`, or deletes the row with `None`.
    fn edit_row(&mut self, table: &str, id: i64, v: Option<&str>);
}

fn binding(index: usize, table: &str, on_conflict: OnConflict) -> StreamBinding {
    let col = |name: &str, nullable| Column {
        name: name.into(),
        ty: if name == "id" {
            LogicalType::Int
        } else {
            LogicalType::Text
        },
        nullable,
        native_type: String::new(),
    };
    StreamBinding {
        index,
        config: StreamConfig {
            source: table.into(),
            destination: table.into(),
            key: None,
            columns: None,
            cursor: None,
            lookback: None,
            delete_missing: false,
            soft_delete_column: None,
            transform: Default::default(),
            on_conflict,
        },
        schema: Schema {
            columns: vec![col("id", false), col("v", false), col("w", true)],
            key: vec![0],
        },
    }
}

fn row(id: i64, v: Option<&str>, w: Option<&str>) -> Record {
    let text = |s: Option<&str>| s.map_or(Value::Null, |s| Value::Text(s.into()));
    Record {
        values: vec![Value::Int(id), text(v), text(w)],
    }
}

fn up(stream: usize, id: i64, v: &str) -> Change {
    Change {
        stream,
        op: Op::Upsert,
        record: row(id, Some(v), Some("w")),
    }
}

fn del(stream: usize, id: i64) -> Change {
    Change {
        stream,
        op: Op::Delete,
        record: row(id, None, None),
    }
}

fn pos(n: u64) -> Position {
    Position(serde_json::json!({ "n": n }))
}

fn scan_all(d: &mut dyn Destination, b: &StreamBinding, page: usize) -> Vec<Record> {
    let mut out: Vec<Record> = Vec::new();
    loop {
        let after: Option<Key> = out.last().map(|r| r.key(&b.schema));
        let rows = d.scan(b, after.as_ref(), page).expect("scan");
        let n = rows.len();
        out.extend(rows);
        if n < page {
            return out;
        }
    }
}

fn ok<T>(r: Result<T>, promise: &str) -> T {
    r.unwrap_or_else(|e| panic!("contract: {promise}: {e}"))
}

/// Runs every check. Uses tables `contract_a`, `contract_b` and `contract_c` and pipelines `contract*`.
pub fn destination_suite(f: &mut dyn DestinationFixture) {
    for t in ["contract_a", "contract_b", "contract_c"] {
        f.create_table(t);
    }
    let caps = f.destination().capabilities();
    let (a, bb) = (
        binding(0, "contract_a", OnConflict::Overwrite),
        binding(1, "contract_b", OnConflict::Overwrite),
    );
    let both = [a.clone(), bb.clone()];
    let mut d = f.destination();

    // Preparation: refuses a missing table, accepts the contract tables, has no checkpoint yet.
    let missing = binding(0, "contract_missing", OnConflict::Overwrite);
    let e = d
        .prepare("contract", &[missing])
        .expect_err("contract: prepare must refuse a missing table");
    assert_eq!(
        e.kind,
        ErrorKind::Schema,
        "contract: a missing table is a schema error: {e}"
    );
    ok(d.prepare("contract", &both), "prepare accepts compatible tables");
    assert_eq!(
        ok(d.read_checkpoint("contract", "s"), "read_checkpoint"),
        None,
        "contract: no checkpoint yet"
    );

    // A batch spanning streams lands with its checkpoint; scans return canonical key order, page by page.
    let batch: Vec<Change> = (1..=7)
        .rev()
        .map(|i| up(0, i, &format!("a{i}")))
        .chain([up(1, 1, "b1"), up(0, 3, "a3-new"), del(0, 5)])
        .collect();
    ok(d.apply("contract", "s", &both, &batch, &pos(1)), "apply a mixed batch");
    assert_eq!(ok(d.read_checkpoint("contract", "s"), "read_checkpoint"), Some(pos(1)));
    let got = scan_all(d.as_mut(), &a, 2);
    let ids: Vec<i64> = got
        .iter()
        .map(|r| match r.values[0] {
            Value::Int(i) => i,
            _ => panic!("contract: id must scan as an integer"),
        })
        .collect();
    assert_eq!(
        ids,
        vec![1, 2, 3, 4, 6, 7],
        "contract: later changes win, deletes remove, scans are ordered"
    );
    assert_eq!(
        got[2],
        row(3, Some("a3-new"), Some("w")),
        "contract: values round-trip exactly"
    );
    assert_eq!(
        scan_all(d.as_mut(), &bb, 10).len(),
        1,
        "contract: every stream of a batch is applied"
    );

    // Replays have no effect (idempotent); empty batches still move the checkpoint.
    if caps.idempotent {
        let before = scan_all(d.as_mut(), &a, 100);
        ok(d.apply("contract", "s", &both, &batch, &pos(1)), "replay");
        assert_eq!(
            scan_all(d.as_mut(), &a, 100),
            before,
            "contract: replaying a batch changes nothing"
        );
        let same = [up(0, 1, "a1"), up(0, 2, "a2")];
        let s = ok(d.apply("contract", "s", &both, &same, &pos(1)), "identical rows");
        assert_eq!(
            s.upserted, 0,
            "contract: rows identical to the destination's must not be rewritten"
        );
    }
    ok(d.apply("contract", "s", &both, &[], &pos(2)), "empty apply");
    assert_eq!(ok(d.read_checkpoint("contract", "s"), "read_checkpoint"), Some(pos(2)));

    // Atomicity: a rejected record (NULL into NOT NULL) rolls back the whole batch and its checkpoint.
    if caps.transactional {
        let bad = Change {
            stream: 0,
            op: Op::Upsert,
            record: row(9, None, None),
        };
        let e = d
            .apply("contract", "s", &both, &[up(0, 8, "a8"), del(1, 1), bad], &pos(3))
            .expect_err("contract: NULL into a NOT NULL column must be refused");
        assert_eq!(
            e.kind,
            ErrorKind::InvalidRecord,
            "contract: a refused value is an invalid record: {e}"
        );
        assert_eq!(
            ok(d.read_checkpoint("contract", "s"), "read_checkpoint"),
            Some(pos(2)),
            "contract: checkpoint rolled back"
        );
        assert_eq!(scan_all(d.as_mut(), &a, 100).len(), 6, "contract: data rolled back");
        assert_eq!(
            scan_all(d.as_mut(), &bb, 100).len(),
            1,
            "contract: every stream rolled back"
        );
    }

    // Resynchronization clears the checkpoint.
    ok(d.clear_checkpoint("contract", "s"), "clear_checkpoint");
    assert_eq!(ok(d.read_checkpoint("contract", "s"), "read_checkpoint"), None);

    // Run exclusion.
    if caps.exclusive_lock {
        ok(d.lock("contract"), "lock");
        let mut other = f.destination();
        let e = other
            .lock("contract")
            .expect_err("contract: a second runner must be locked out");
        assert_eq!(
            e.kind,
            ErrorKind::Locked,
            "contract: lock contention is a Locked error: {e}"
        );
        ok(other.lock("contract_other"), "locks are per pipeline");
    }
    drop(d);

    // Parallel workers (ADR-010): sessions of one run apply different streams at once, each fenced by its stream
    // lock.
    if caps.parallel_apply {
        let (mut w1, mut w2) = (f.destination(), f.destination());
        ok(w1.prepare("contract_p", &both), "prepare (worker 1)");
        ok(w2.prepare("contract_p", &both), "prepare (worker 2)");
        ok(w1.lock("contract_p:contract_a"), "stream lock");
        let e = w2
            .lock("contract_p:contract_a")
            .expect_err("contract: a stream lock held by another session must refuse");
        assert_eq!(
            e.kind,
            ErrorKind::Locked,
            "contract: stream lock contention is Locked: {e}"
        );
        ok(w2.lock("contract_p:contract_b"), "stream locks are per stream");
        std::thread::scope(|s| {
            s.spawn(|| {
                ok(
                    w1.apply("contract_p", "contract_a", &both, &[up(0, 100, "p")], &pos(1)),
                    "apply",
                )
            });
            s.spawn(|| {
                ok(
                    w2.apply("contract_p", "contract_b", &both, &[up(1, 100, "q")], &pos(2)),
                    "apply",
                )
            });
        });
        for (scope, n) in [("contract_a", 1), ("contract_b", 2)] {
            assert_eq!(
                ok(w1.read_checkpoint("contract_p", scope), "read_checkpoint"),
                Some(pos(n)),
                "contract: concurrent batches each land with their checkpoint"
            );
        }
    }

    // Conflict detection (ADR-009).
    if caps.conflict_detection {
        let c = binding(0, "contract_c", OnConflict::Fail);
        let cs = std::slice::from_ref(&c);
        let mut d = f.destination();
        ok(d.prepare("contract_c", cs), "prepare with conflict detection");
        ok(
            d.apply(
                "contract_c",
                "contract_c",
                cs,
                &[up(0, 1, "x"), up(0, 2, "y"), up(0, 3, "z")],
                &pos(1),
            ),
            "apply",
        );
        f.edit_row("contract_c", 2, Some("edited"));
        f.edit_row("contract_c", 3, None);
        for change in [up(0, 2, "y2"), up(0, 3, "z2"), del(0, 2)] {
            let e = d
                .apply("contract_c", "contract_c", cs, &[up(0, 1, "x2"), change], &pos(2))
                .expect_err("contract: a change to a row edited by someone else must be a conflict");
            assert_eq!(e.kind, ErrorKind::Conflict, "contract: {e}");
        }
        let rows = scan_all(d.as_mut(), &c, 100);
        assert_eq!(
            rows[0],
            row(1, Some("x"), Some("w")),
            "contract: a conflicting batch rolls back"
        );
        assert_eq!(rows[1], row(2, Some("edited"), Some("w")), "contract: the edit is kept");
        ok(
            d.apply(
                "contract_c",
                "contract_c",
                cs,
                &[del(0, 3), up(0, 2, "edited")],
                &pos(3),
            ),
            "agreeing changes",
        );
        ok(d.clear_checkpoint("contract_c", "contract_c"), "clear_checkpoint");
        f.edit_row("contract_c", 1, Some("edited"));
        ok(
            d.apply("contract_c", "contract_c", cs, &[up(0, 1, "x3")], &pos(4)),
            "a resync adopts rows again",
        );
    }
}
