use super::*;
use std::time::Duration;
use syncforge_core::config::{StreamConfig, TlsMode};
use syncforge_core::model::{Column, Schema};

fn ep(path: &std::path::Path) -> Endpoint {
    Endpoint {
        kind: "sqlite".into(),
        url: None,
        path: Some(path.to_path_buf()),
        password: None,
        tls: TlsMode::Disable,
        ca_file: None,
        connect_timeout: Duration::from_secs(1),
        statement_timeout: Duration::from_secs(1),
    }
}

fn col(name: &str, ty: LogicalType, nullable: bool) -> Column {
    Column {
        name: name.into(),
        ty,
        nullable,
        native_type: String::new(),
    }
}

fn binding(table: &str, cols: Vec<Column>) -> StreamBinding {
    StreamBinding {
        index: 0,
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
            on_conflict: Default::default(),
        },
        schema: Schema {
            columns: cols,
            key: vec![0],
        },
    }
}

fn up(vals: Vec<Value>) -> Change {
    Change {
        stream: 0,
        op: Op::Upsert,
        record: Record { values: vals },
    }
}

fn setup(sql: &str) -> (tempfile::TempDir, std::path::PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("d.db");
    Connection::open(&p).unwrap().execute_batch(sql).unwrap();
    (dir, p)
}

#[test]
fn values_round_trip_exactly_and_replays_are_no_ops() {
    let (_d, p) =
        setup("CREATE TABLE t (id TEXT PRIMARY KEY, amount TEXT, f REAL, ok INTEGER, raw BLOB, doc TEXT, at TEXT)");
    let b = binding(
        "t",
        vec![
            col("id", LogicalType::Text, false),
            col("amount", LogicalType::Decimal, true),
            col("f", LogicalType::Float, true),
            col("ok", LogicalType::Bool, true),
            col("raw", LogicalType::Bytes, true),
            col("doc", LogicalType::Json, true),
            col("at", LogicalType::TimestampTz, true),
        ],
    );
    let rows = vec![
        up(vec![
            Value::Text("b".into()),
            Value::Decimal("1.10".into()),
            Value::Float(f64::INFINITY),
            Value::Bool(true),
            Value::Bytes(vec![0, 255]),
            Value::Json(serde_json::json!(null)),
            Value::TimestampTz("2026-01-01 08:00:00+00".into()),
        ]),
        up(vec![
            Value::Text("B".into()),
            Value::Decimal("007".into()),
            Value::Null,
            Value::Bool(false),
            Value::Null,
            Value::Null,
            Value::Null,
        ]),
    ];
    let mut d = SqliteDestination::new(&ep(&p)).unwrap();
    d.lock("p").unwrap();
    d.prepare("p", std::slice::from_ref(&b)).unwrap();
    let cp = Position(serde_json::json!({"n": 1}));
    assert_eq!(
        d.apply("p", "t", std::slice::from_ref(&b), &rows, &cp)
            .unwrap()
            .upserted,
        2
    );
    assert_eq!(
        d.apply("p", "t", std::slice::from_ref(&b), &rows, &cp)
            .unwrap()
            .upserted,
        0,
        "identical rows are not rewritten"
    );
    assert_eq!(d.read_checkpoint("p", "t").unwrap(), Some(cp));
    let back = d.scan(&b, None, 10).unwrap();
    // Bytewise order: 'B' < 'b'.
    assert_eq!(back[0].values, rows[1].record.values);
    assert_eq!(back[1].values, rows[0].record.values);
    let after = d.scan(&b, Some(&Key(vec![Value::Text("B".into())])), 10).unwrap();
    assert_eq!(after.len(), 1);
}

#[test]
fn lossy_affinities_are_refused_with_a_remedy() {
    let (_d, p) = setup("CREATE TABLE t (id INTEGER PRIMARY KEY, code NUMERIC, f INTEGER)");
    let mut d = SqliteDestination::new(&ep(&p)).unwrap();
    let b = binding(
        "t",
        vec![col("id", LogicalType::Int, false), col("code", LogicalType::Text, true)],
    );
    let e = d.prepare("p", &[b]).unwrap_err();
    assert_eq!(e.kind, ErrorKind::Schema);
    assert!(e.message.contains("Numeric affinity"), "{e}");
    assert!(e.hint.unwrap().contains("TEXT"));
    let b = binding(
        "t",
        vec![col("id", LogicalType::Int, false), col("f", LogicalType::Float, true)],
    );
    assert!(d.prepare("p", &[b]).is_err());
}

#[test]
fn nan_is_refused_not_stored_as_null() {
    let (_d, p) = setup("CREATE TABLE t (id INTEGER PRIMARY KEY, f REAL)");
    let mut d = SqliteDestination::new(&ep(&p)).unwrap();
    let b = binding(
        "t",
        vec![col("id", LogicalType::Int, false), col("f", LogicalType::Float, true)],
    );
    d.prepare("p", std::slice::from_ref(&b)).unwrap();
    let e = d
        .apply(
            "p",
            "t",
            std::slice::from_ref(&b),
            &[up(vec![Value::Int(1), Value::Float(f64::NAN)])],
            &Position::start(),
        )
        .unwrap_err();
    assert_eq!(e.kind, ErrorKind::InvalidRecord);
    assert_eq!(d.read_checkpoint("p", "t").unwrap(), None);
}

#[test]
fn second_runner_is_locked_out() {
    let (_d, p) = setup("CREATE TABLE t (id INTEGER PRIMARY KEY)");
    let mut a = SqliteDestination::new(&ep(&p)).unwrap();
    let mut b = SqliteDestination::new(&ep(&p)).unwrap();
    a.lock("x").unwrap();
    assert_eq!(b.lock("x").unwrap_err().kind, ErrorKind::Locked);
    b.lock("y").unwrap();
    drop(a);
    b.lock("x").unwrap();
}

#[test]
fn missing_database_is_not_created() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("absent.db");
    let mut d = SqliteDestination::new(&ep(&p)).unwrap();
    let b = binding("t", vec![col("id", LogicalType::Int, false)]);
    assert_eq!(d.prepare("p", &[b]).unwrap_err().kind, ErrorKind::Schema);
    assert!(!p.exists());
}

/// Keys whose SQLite order or equality differs from the canonical one are refused: decimal keys (stored as text,
/// ordered as text) and keys under a non-binary collation (NOCASE would merge 'a' and 'A'). Binary text keys work
/// with and without rowid.
#[test]
fn keys_must_order_and_compare_like_the_source() {
    let (_d, p) = setup(
        "CREATE TABLE dec (id TEXT PRIMARY KEY, v TEXT);
         CREATE TABLE nocase (id TEXT PRIMARY KEY COLLATE NOCASE, v TEXT);
         CREATE TABLE plain (id TEXT PRIMARY KEY, v TEXT);
         CREATE TABLE norowid (id TEXT PRIMARY KEY, v TEXT) WITHOUT ROWID;
         CREATE TABLE ints (id INTEGER PRIMARY KEY, v TEXT);",
    );
    let mut d = SqliteDestination::new(&ep(&p)).unwrap();
    let b = |t: &str, ty: LogicalType| binding(t, vec![col("id", ty, false), col("v", LogicalType::Text, true)]);
    let e = d.prepare("p", &[b("dec", LogicalType::Decimal)]).unwrap_err();
    assert!(e.message.contains("decimal"), "{e}");
    let e = d.prepare("p", &[b("nocase", LogicalType::Text)]).unwrap_err();
    assert!(e.message.contains("no primary key or unique index"), "{e}");
    d.prepare("p", &[b("plain", LogicalType::Text)]).unwrap();
    d.prepare("p", &[b("norowid", LogicalType::Text)]).unwrap();
    d.prepare("p", &[b("ints", LogicalType::Int)]).unwrap();
}

/// A NOCASE column must not hide a case-only change from the skip-unchanged guard.
#[test]
fn case_only_change_in_a_nocase_column_is_applied() {
    let (_d, p) = setup("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT COLLATE NOCASE)");
    let mut d = SqliteDestination::new(&ep(&p)).unwrap();
    let b = binding(
        "t",
        vec![col("id", LogicalType::Int, false), col("v", LogicalType::Text, true)],
    );
    d.prepare("p", std::slice::from_ref(&b)).unwrap();
    for v in ["Bob", "bob"] {
        d.apply(
            "p",
            "t",
            std::slice::from_ref(&b),
            &[up(vec![Value::Int(1), Value::Text(v.into())])],
            &Position::start(),
        )
        .unwrap();
    }
    let v: String = Connection::open(&p)
        .unwrap()
        .query_row("SELECT v FROM t", [], |r| r.get(0))
        .unwrap();
    assert_eq!(v, "bob");
}

#[test]
fn destination_edits_to_tracked_rows_are_conflicts() {
    let (_d, p) = setup("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)");
    let mut b = binding(
        "t",
        vec![col("id", LogicalType::Int, false), col("v", LogicalType::Text, true)],
    );
    b.config.on_conflict = syncforge_core::config::OnConflict::Fail;
    let row = |id: i64, v: &str| up(vec![Value::Int(id), Value::Text(v.into())]);
    let del = |id: i64| Change {
        op: Op::Delete,
        ..row(id, "")
    };
    let mut d = SqliteDestination::new(&ep(&p)).unwrap();
    d.prepare("p", std::slice::from_ref(&b)).unwrap();
    let pos = |n: i64| Position(serde_json::json!({ "n": n }));
    let bs = std::slice::from_ref(&b);
    // A row that existed before SyncForge wrote it is adopted.
    Connection::open(&p)
        .unwrap()
        .execute("INSERT INTO t VALUES (9, 'theirs')", [])
        .unwrap();
    d.apply(
        "p",
        "t",
        bs,
        &[row(1, "a"), row(2, "b"), row(3, "c"), row(9, "ours")],
        &pos(1),
    )
    .unwrap();
    // Untouched rows update; an edited row and a deleted row conflict, and the batch rolls back entirely.
    let ext = Connection::open(&p).unwrap();
    ext.execute_batch("UPDATE t SET v = 'edited' WHERE id = 2; DELETE FROM t WHERE id = 3;")
        .unwrap();
    d.apply("p", "t", bs, &[row(1, "a2")], &pos(2)).unwrap();
    for (c, why) in [
        (row(2, "b2"), "changed"),
        (row(3, "c2"), "deleted"),
        (del(2), "changed"),
    ] {
        let e = d.apply("p", "t", bs, &[row(1, "a3"), c], &pos(3)).unwrap_err();
        assert_eq!(e.kind, ErrorKind::Conflict);
        assert!(
            e.message.contains(why) && !e.message.contains("edited"),
            "{}",
            e.message
        );
    }
    let v1: String = ext.query_row("SELECT v FROM t WHERE id = 1", [], |r| r.get(0)).unwrap();
    assert_eq!(v1, "a2", "the conflicting batch rolled back");
    assert_eq!(d.read_checkpoint("p", "t").unwrap(), Some(pos(2)));
    // Agreeing changes are not conflicts: deleting a row deleted here, writing the value already here.
    d.apply("p", "t", bs, &[del(3), row(2, "edited")], &pos(4)).unwrap();
    d.apply("p", "t", bs, &[row(2, "b3")], &pos(5)).unwrap();
    // A resync forgets the tracked rows, so the next writes adopt them.
    ext.execute("UPDATE t SET v = 'edited again' WHERE id = 2", []).unwrap();
    d.clear_checkpoint("p", "t").unwrap();
    d.apply("p", "t", bs, &[row(2, "b4")], &pos(1)).unwrap();
}

struct SqliteFixture {
    path: std::path::PathBuf,
}

impl syncforge_core::contract::DestinationFixture for SqliteFixture {
    fn destination(&mut self) -> Box<dyn Destination> {
        Box::new(SqliteDestination::new(&ep(&self.path)).unwrap())
    }
    fn create_table(&mut self, name: &str) {
        Connection::open(&self.path)
            .unwrap()
            .execute_batch(&format!(
                "CREATE TABLE {name} (id INTEGER PRIMARY KEY, v TEXT NOT NULL, w TEXT)"
            ))
            .unwrap();
    }
    fn edit_row(&mut self, table: &str, id: i64, v: Option<&str>) {
        let c = Connection::open(&self.path).unwrap();
        match v {
            Some(v) => c.execute(
                &format!("UPDATE {table} SET v = ?1 WHERE id = ?2"),
                rusqlite::params![v, id],
            ),
            None => c.execute(&format!("DELETE FROM {table} WHERE id = ?1"), [id]),
        }
        .unwrap();
    }
}

#[test]
fn sqlite_destination_meets_the_contract() {
    let (_d, path) = setup("");
    syncforge_core::contract::destination_suite(&mut SqliteFixture { path });
}
