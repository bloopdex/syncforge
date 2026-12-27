//! Integration tests on real PostgreSQL (skipped with a notice when no binaries are available; CI requires them).

use super::*;
use std::time::Duration;
use syncforge_core::config::{Endpoint, Mode, StreamConfig, TlsMode};
use syncforge_core::connector::{Destination, Position, Source, StreamBinding};
use syncforge_core::model::{Key, Op};
use syncforge_testkit::PgCluster;

fn ep(pg: &PgCluster, db: &str) -> Endpoint {
    Endpoint {
        kind: "postgres".into(),
        url: Some(pg.url(db)),
        path: None,
        password: None,
        tls: TlsMode::Disable,
        ca_file: None,
        connect_timeout: Duration::from_secs(10),
        statement_timeout: Duration::from_secs(60),
    }
}

fn stream(src: &str) -> StreamConfig {
    StreamConfig {
        source: src.into(),
        destination: src.into(),
        key: None,
        columns: None,
        cursor: None,
        lookback: None,
        delete_missing: false,
        soft_delete_column: None,
        transform: Default::default(),
        on_conflict: Default::default(),
    }
}

fn bind(s: &mut PgSource, sc: StreamConfig, mode: Mode) -> StreamBinding {
    let schema = s.discover(&sc, mode).unwrap();
    StreamBinding {
        index: 0,
        config: sc,
        schema,
    }
}

const TYPES: &str = "CREATE TABLE public.items (
    id text PRIMARY KEY, n numeric(12,3), f float8, b bool, bin bytea, ts timestamptz, d date, j jsonb,
    u uuid, arr int[], note varchar(10));";

#[test]
fn text_keys_page_in_bytewise_order_and_round_trip_every_type() {
    let Some(pg) = PgCluster::start() else { return };
    pg.create_database("src");
    pg.create_database("dst");
    pg.exec("src", TYPES);
    pg.exec("dst", TYPES);
    // Mixed case and non-ASCII keys: a locale collation would order these differently from bytewise.
    pg.exec(
        "src",
        "INSERT INTO items VALUES
          ('b', 1.5, 'NaN', true, '\\x00ff', '2026-01-01 10:00+02', '2026-02-03', '{\"k\": [1, null]}',
           'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11', '{1,2}', 'x'),
          ('B', -0.001, '-Infinity', false, '', NULL, NULL, 'null', NULL, '{}', NULL),
          ('é', NULL, 1e300, NULL, NULL, NULL, NULL, NULL, NULL, NULL, ''),
          ('a', 0, -0.0, NULL, NULL, NULL, NULL, '\"s\"', NULL, NULL, NULL);",
    );
    let mut src = PgSource::new(ep(&pg, "src"));
    let b = bind(&mut src, stream("public.items"), Mode::Full);
    let mut dst = PgDestination::new(ep(&pg, "dst"));
    dst.lock("p").unwrap();
    dst.prepare("p", std::slice::from_ref(&b)).unwrap();
    // Page size 1 exercises keyset continuation from every key.
    let mut pos = Position::start();
    let mut keys = Vec::new();
    loop {
        let batch = src.read(&b, Mode::Full, &pos, 1).unwrap();
        for c in &batch.changes {
            keys.push(c.record.values[0].to_text().unwrap());
        }
        dst.apply("p", b.scope(), std::slice::from_ref(&b), &batch.changes, &batch.next)
            .unwrap();
        pos = batch.next;
        if batch.exhausted {
            break;
        }
    }
    assert_eq!(keys, vec!["B", "a", "b", "é"]);
    let q = "SELECT * FROM items";
    assert_eq!(pg.table_digest("src", q), pg.table_digest("dst", q));
    assert_eq!(dst.read_checkpoint("p", b.scope()).unwrap(), Some(pos));
    // Destination scan returns the same records in the same order.
    let all_src = src.scan(&b, None, 100).unwrap();
    let all_dst = dst.scan(&b, None, 100).unwrap();
    assert_eq!(all_src.len(), 4);
    for (s, d) in all_src.iter().zip(&all_dst) {
        assert_eq!(s.content_hash(), d.content_hash());
    }
}

#[test]
fn replaying_a_batch_changes_nothing() {
    let Some(pg) = PgCluster::start() else { return };
    pg.create_database("src");
    pg.create_database("dst");
    let ddl = "CREATE TABLE t (id int PRIMARY KEY, v text);";
    pg.exec(
        "src",
        &format!("{ddl} INSERT INTO t SELECT g, 'v' || g FROM generate_series(1, 50) g;"),
    );
    pg.exec("dst", ddl);
    let mut src = PgSource::new(ep(&pg, "src"));
    let b = bind(&mut src, stream("t"), Mode::Full);
    let mut dst = PgDestination::new(ep(&pg, "dst"));
    dst.prepare("p", std::slice::from_ref(&b)).unwrap();
    let batch = src.read(&b, Mode::Full, &Position::start(), 100).unwrap();
    let first = dst
        .apply("p", "t", std::slice::from_ref(&b), &batch.changes, &batch.next)
        .unwrap();
    let again = dst
        .apply("p", "t", std::slice::from_ref(&b), &batch.changes, &batch.next)
        .unwrap();
    assert_eq!(first.upserted, 50);
    assert_eq!(again.upserted, 0, "identical rows are not rewritten");
}

#[test]
fn second_runner_is_locked_out_until_the_first_disconnects() {
    let Some(pg) = PgCluster::start() else { return };
    let mut a = PgDestination::new(ep(&pg, "postgres"));
    let mut b = PgDestination::new(ep(&pg, "postgres"));
    a.lock("pipe").unwrap();
    assert_eq!(b.lock("pipe").unwrap_err().kind, ErrorKind::Locked);
    b.lock("other-pipe").unwrap();
    drop(a);
    // Advisory locks are released by the server when the session ends (no stale lock after a crash).
    let mut ok = false;
    for _ in 0..50 {
        if b.lock("pipe").is_ok() {
            ok = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(ok);
}

#[test]
fn incremental_pages_by_cursor_then_key_and_rewinds_on_resume() {
    let Some(pg) = PgCluster::start() else { return };
    pg.exec(
        "postgres",
        "CREATE TABLE ev (id int PRIMARY KEY, ts timestamptz, deleted_at timestamptz);
         INSERT INTO ev VALUES (1, '2026-01-01 00:00Z', NULL), (2, '2026-01-01 00:00Z', NULL),
                               (3, '2026-01-01 00:10Z', '2026-01-02Z'), (4, NULL, NULL);",
    );
    let mut src = PgSource::new(ep(&pg, "postgres"));
    let mut sc = stream("ev");
    sc.cursor = Some("ts".into());
    sc.soft_delete_column = Some("deleted_at".into());
    sc.lookback = Some(Duration::from_secs(60));
    let b = bind(&mut src, sc, Mode::Incremental);
    let p1 = src.read(&b, Mode::Incremental, &Position::start(), 1).unwrap();
    let p2 = src.read(&b, Mode::Incremental, &p1.next, 1).unwrap();
    let p3 = src.read(&b, Mode::Incremental, &p2.next, 5).unwrap();
    let ids = |r: &syncforge_core::connector::ReadBatch| {
        r.changes
            .iter()
            .map(|c| (c.record.values[0].clone(), c.op))
            .collect::<Vec<_>>()
    };
    use syncforge_core::model::Value::Int;
    assert_eq!(ids(&p1), vec![(Int(1), Op::Upsert)]);
    assert_eq!(
        ids(&p2),
        vec![(Int(2), Op::Upsert)],
        "same cursor value continues by key"
    );
    assert_eq!(
        ids(&p3),
        vec![(Int(3), Op::Delete)],
        "soft-deleted rows become deletes; NULL cursors are skipped"
    );
    assert!(p3.exhausted);
    // A new run rewinds 60 s before the stored cursor: row 3 (at 00:10) is re-read, rows at 00:00 are not.
    let resumed = src.resume_position(&b, Mode::Incremental, Some(&p3.next)).unwrap();
    let again = src.read(&b, Mode::Incremental, &resumed, 10).unwrap();
    assert_eq!(ids(&again), vec![(Int(3), Op::Delete)]);
}

#[test]
fn destination_refuses_tables_it_cannot_upsert_safely() {
    let Some(pg) = PgCluster::start() else { return };
    pg.exec(
        "postgres",
        "CREATE TABLE s (id int PRIMARY KEY, v text);
         CREATE TABLE no_key (id int, v text);
         CREATE TABLE extra_required (id int PRIMARY KEY, v text, must text NOT NULL);
         CREATE TABLE missing_col (id int PRIMARY KEY);",
    );
    let mut src = PgSource::new(ep(&pg, "postgres"));
    for (dest, needle) in [
        ("no_key", "no primary key or unique index"),
        ("extra_required", "NOT NULL without a default"),
        ("missing_col", "has no column v"),
        ("nope", "does not exist"),
    ] {
        let mut sc = stream("s");
        sc.destination = dest.into();
        let b = bind(&mut src, sc, Mode::Full);
        let mut d = PgDestination::new(ep(&pg, "postgres"));
        let e = d.prepare("p", &[b]).unwrap_err();
        assert_eq!(e.kind, ErrorKind::Schema);
        assert!(e.message.contains(needle), "{dest}: {e}");
    }
    let mut sc = stream("no_key");
    let e = src.discover(&sc, Mode::Full).unwrap_err();
    assert!(e.message.contains("no primary key"), "{e}");
    sc.key = Some(vec!["id".into()]);
    let e = src.discover(&sc, Mode::Full).unwrap_err();
    assert!(e.message.contains("nullable"), "{e}");
}

#[test]
fn invalid_values_are_record_errors_and_roll_back_the_batch() {
    let Some(pg) = PgCluster::start() else { return };
    pg.exec(
        "postgres",
        "CREATE TABLE s (id int PRIMARY KEY, v text); INSERT INTO s VALUES (1, 'ok'), (2, 'far too long');
         CREATE TABLE d (id int PRIMARY KEY, v varchar(5));",
    );
    let mut src = PgSource::new(ep(&pg, "postgres"));
    let mut sc = stream("s");
    sc.destination = "d".into();
    let b = bind(&mut src, sc, Mode::Full);
    let mut d = PgDestination::new(ep(&pg, "postgres"));
    d.prepare("p", std::slice::from_ref(&b)).unwrap();
    let batch = src.read(&b, Mode::Full, &Position::start(), 10).unwrap();
    let e = d
        .apply("p", "d", std::slice::from_ref(&b), &batch.changes, &batch.next)
        .unwrap_err();
    assert_eq!(e.kind, ErrorKind::InvalidRecord, "{e}");
    assert!(
        !e.message.contains("far too long"),
        "row values must not appear in errors: {e}"
    );
    assert_eq!(
        pg.scalar_i64("postgres", "SELECT count(*) FROM d"),
        0,
        "the whole batch rolled back"
    );
    assert_eq!(
        d.read_checkpoint("p", "d").unwrap(),
        None,
        "the checkpoint did not advance"
    );
    // PostgreSQL quotes the rejected value in this message (`invalid input value for enum …: "…"`).
    pg.exec(
        "postgres",
        "CREATE TYPE level AS ENUM ('low'); CREATE TABLE s2 (id int PRIMARY KEY, v text);
         INSERT INTO s2 VALUES (1, 'top-secret-value'); CREATE TABLE d2 (id int PRIMARY KEY, v level);",
    );
    let mut sc = stream("s2");
    sc.destination = "d2".into();
    let b = bind(&mut src, sc, Mode::Full);
    d.prepare("p", std::slice::from_ref(&b)).unwrap();
    let batch = src.read(&b, Mode::Full, &Position::start(), 10).unwrap();
    let e = d
        .apply("p", "d2", std::slice::from_ref(&b), &batch.changes, &batch.next)
        .unwrap_err();
    assert_eq!(e.kind, ErrorKind::InvalidRecord, "{e}");
    assert!(
        !e.message.contains("top-secret-value") && e.message.contains("\"…\""),
        "{e}"
    );
    assert!(e.message.contains("level"), "the error still says what was wrong: {e}");
    let _ = Key(vec![]);
}

#[test]
fn unreachable_server_is_a_transient_connection_error() {
    let mut e = ep_unreachable();
    e.connect_timeout = Duration::from_secs(2);
    let mut s = PgSource::new(e);
    let err = s.discover(&stream("t"), Mode::Full).unwrap_err();
    assert_eq!(err.kind, ErrorKind::Connection);
    assert!(err.is_transient());
}

fn ep_unreachable() -> Endpoint {
    Endpoint {
        kind: "postgres".into(),
        url: Some(format!(
            "postgres://postgres@127.0.0.1:{}/x",
            syncforge_testkit::free_port()
        )),
        path: None,
        password: None,
        tls: TlsMode::Disable,
        ca_file: None,
        connect_timeout: Duration::from_secs(2),
        statement_timeout: Duration::from_secs(5),
    }
}

/// Enum and fixed-width `char` keys are text in the canonical model; they must page and reconcile like text.
#[test]
fn enum_and_char_keys_page_and_scan() {
    let Some(pg) = PgCluster::start() else { return };
    pg.create_database("src");
    pg.create_database("dst");
    let ddl = "CREATE TYPE mood AS ENUM ('sad', 'ok', 'Happy');
        CREATE TABLE public.moods (m mood PRIMARY KEY, c char(3) NOT NULL UNIQUE, n int);";
    pg.exec("src", ddl);
    pg.exec("dst", ddl);
    pg.exec(
        "src",
        "INSERT INTO moods VALUES ('sad', 'b', 1), ('ok', 'a ', 2), ('Happy', 'C', 3);",
    );
    for key in [None, Some(vec!["c".to_string()])] {
        pg.exec("dst", "TRUNCATE moods");
        let mut src = PgSource::new(ep(&pg, "src"));
        let mut sc = stream("public.moods");
        sc.key = key.clone();
        let b = bind(&mut src, sc, Mode::Full);
        let mut dst = PgDestination::new(ep(&pg, "dst"));
        dst.lock("p").unwrap();
        dst.prepare("p", std::slice::from_ref(&b)).unwrap();
        let mut pos = Position::start();
        let mut n = 0;
        loop {
            let batch = src.read(&b, Mode::Full, &pos, 1).unwrap();
            n += batch.changes.len();
            dst.apply("p", b.scope(), std::slice::from_ref(&b), &batch.changes, &batch.next)
                .unwrap();
            pos = batch.next;
            if batch.exhausted {
                break;
            }
        }
        assert_eq!(n, 3, "{key:?}");
        let mut after: Option<Key> = None;
        let mut scanned = 0;
        loop {
            let page = dst.scan(&b, after.as_ref(), 1).unwrap();
            if page.is_empty() {
                break;
            }
            scanned += page.len();
            after = Some(page.last().unwrap().key(&b.schema));
        }
        assert_eq!(scanned, 3, "{key:?}");
        assert_eq!(
            pg.table_digest("src", "SELECT * FROM moods"),
            pg.table_digest("dst", "SELECT * FROM moods"),
            "{key:?}"
        );
    }
}

/// A boolean soft-delete flag deletes only rows where it is true; `false` and `NULL` are live rows (D6).
#[test]
fn boolean_soft_delete_flag_deletes_only_true_rows() {
    let Some(pg) = PgCluster::start() else { return };
    pg.exec(
        "postgres",
        "CREATE TABLE t (id int PRIMARY KEY, v int NOT NULL, is_deleted bool);
         INSERT INTO t VALUES (1, 1, false), (2, 2, true), (3, 3, NULL);",
    );
    let mut src = PgSource::new(ep(&pg, "postgres"));
    let mut sc = stream("t");
    sc.cursor = Some("v".into());
    sc.soft_delete_column = Some("is_deleted".into());
    let b = bind(&mut src, sc, Mode::Incremental);
    let batch = src.read(&b, Mode::Incremental, &Position::start(), 10).unwrap();
    let ops: Vec<(i64, Op)> = batch
        .changes
        .iter()
        .map(|c| (c.record.values[0].to_text().unwrap().parse().unwrap(), c.op))
        .collect();
    assert_eq!(ops, vec![(1, Op::Upsert), (2, Op::Delete), (3, Op::Upsert)]);
}

/// The skip-unchanged guard compares exact text forms: a `json` column (no equality operator) works, a change only
/// visible in the text (json key order, numeric scale) is applied, and an identical replay still writes nothing.
#[test]
fn changes_visible_only_in_text_form_are_applied() {
    let Some(pg) = PgCluster::start() else { return };
    pg.create_database("src");
    pg.create_database("dst");
    let ddl = "CREATE TABLE t (id int PRIMARY KEY, j json, jb jsonb, n numeric, s text);";
    pg.exec("src", ddl);
    pg.exec("dst", ddl);
    pg.exec(
        "src",
        r#"INSERT INTO t VALUES (1, '{"a": 1, "b": 2}', '{"x": 1}', 1.5, 'Bob')"#,
    );
    let mut src = PgSource::new(ep(&pg, "src"));
    let b = bind(&mut src, stream("t"), Mode::Full);
    let mut dst = PgDestination::new(ep(&pg, "dst"));
    dst.lock("p").unwrap();
    dst.prepare("p", std::slice::from_ref(&b)).unwrap();
    let mut copy = |dst: &mut PgDestination| {
        let batch = src.read(&b, Mode::Full, &Position::start(), 10).unwrap();
        dst.apply("p", b.scope(), std::slice::from_ref(&b), &batch.changes, &batch.next)
            .unwrap()
    };
    copy(&mut dst);
    pg.exec(
        "src",
        r#"UPDATE t SET j = '{"b": 2,  "a": 1, "a": 3}', n = 1.50,
             jb = '{"big": 12345678901234567890123, "frac": 0.12345678901234567890}'"#,
    );
    assert_eq!(copy(&mut dst).upserted, 1);
    assert_eq!(
        pg.table_digest("src", "SELECT * FROM t"),
        pg.table_digest("dst", "SELECT * FROM t")
    );
    assert_eq!(copy(&mut dst).upserted, 0, "an identical replay writes nothing");
}

#[test]
fn destination_columns_that_would_alter_values_are_refused() {
    let Some(pg) = PgCluster::start() else { return };
    pg.create_database("src");
    pg.create_database("dst");
    pg.exec(
        "src",
        "CREATE TABLE t (id int PRIMARY KEY, n numeric(12,4), f float8, ts timestamp(6), c text, j json, k bigint);",
    );
    let mut src = PgSource::new(ep(&pg, "src"));
    let b = bind(&mut src, stream("t"), Mode::Full);
    let ok = "id int PRIMARY KEY, n numeric(12,4), f float8, ts timestamp, c text, j json, k bigint";
    let cases = [
        (ok.replace("n numeric(12,4)", "n numeric(12,2)"), "smaller scale"),
        (ok.replace("n numeric(12,4)", "n numeric(10,4)"), "fewer integer digits"),
        (ok.replace("f float8", "f real"), "real rounds"),
        (ok.replace("ts timestamp", "ts timestamp(3)"), "fractional seconds"),
        (ok.replace("c text", "c char(10)"), "pads"),
        (ok.replace("j json", "j jsonb"), "types differ"),
        (ok.replace("k bigint", "k text"), "types differ"),
    ];
    for (i, (cols, why)) in cases.iter().enumerate() {
        pg.exec("dst", &format!("DROP TABLE IF EXISTS t; CREATE TABLE t ({cols});"));
        let mut dst = PgDestination::new(ep(&pg, "dst"));
        dst.lock(&format!("p{i}")).unwrap();
        let e = dst.prepare("p", std::slice::from_ref(&b)).unwrap_err();
        assert_eq!(e.kind, ErrorKind::Schema, "{cols}");
        assert!(e.message.contains(why), "{cols}: {e}");
    }
    // Same or wider types are accepted.
    let wider = "id bigint PRIMARY KEY, n numeric, f float8, ts timestamp(6), c varchar, j json, k numeric(20)";
    pg.exec("dst", &format!("DROP TABLE t; CREATE TABLE t ({wider});"));
    let mut dst = PgDestination::new(ep(&pg, "dst"));
    dst.lock("p").unwrap();
    dst.prepare("p", std::slice::from_ref(&b)).unwrap();
}

fn cdc_cfg() -> syncforge_core::config::CdcConfig {
    syncforge_core::config::CdcConfig {
        publication: "pub".into(),
        slot: "sf_test".into(),
        bidirectional: false,
    }
}

fn cdc_bindings(src: &mut PgSource, tables: &[&str]) -> Vec<StreamBinding> {
    tables
        .iter()
        .enumerate()
        .map(|(index, t)| {
            let sc = stream(t);
            StreamBinding {
                index,
                schema: src.discover(&sc, Mode::Cdc).unwrap(),
                config: sc,
            }
        })
        .collect()
}

/// Reads the log to the end in small batches, applying each batch with its checkpoint.
fn drain(src: &mut PgSource, dst: &mut PgDestination, bindings: &[StreamBinding], mut pos: Position) -> Position {
    loop {
        let batch = src.cdc_read(&cdc_cfg(), bindings, &pos, 3).unwrap();
        dst.apply("p", "@cdc", bindings, &batch.changes, &batch.next).unwrap();
        pos = batch.next;
        if batch.exhausted {
            return pos;
        }
    }
}

const CDC_DDL: &str = "CREATE TABLE t (id int PRIMARY KEY, v text, big text, n numeric);
                       CREATE TABLE k (a text, b int, note text, PRIMARY KEY (a, b));";

#[test]
fn cdc_applies_logged_changes_in_commit_order() {
    let Some(pg) = PgCluster::start() else { return };
    pg.create_database("src");
    pg.create_database("dst");
    pg.exec("src", CDC_DDL);
    pg.exec("dst", CDC_DDL);
    pg.exec("src", "CREATE PUBLICATION pub FOR TABLE t, k");
    let mut src = PgSource::new(ep(&pg, "src"));
    let bindings = cdc_bindings(&mut src, &["t", "k"]);
    let mut dst = PgDestination::new(ep(&pg, "dst"));
    dst.lock("p").unwrap();
    dst.prepare("p", &bindings).unwrap();
    let start = src.cdc_start(&cdc_cfg(), &bindings, true).unwrap();
    pg.exec(
        "src",
        "INSERT INTO t VALUES (1, 'a', (SELECT string_agg(md5(i::text), '') FROM generate_series(1, 5000) i), 1.50),
                              (2, 'b', NULL, 2), (3, 'c', 'small', 3);
         UPDATE t SET v = 'a2' WHERE id = 1;                       -- big is unchanged and TOASTed
         UPDATE t SET id = 10 WHERE id = 2;                        -- key change
         DELETE FROM t WHERE id = 3;
         BEGIN; INSERT INTO k VALUES ('x', 1, 'n'); UPDATE k SET b = 2 WHERE a = 'x';
                UPDATE t SET n = 9.000 WHERE id = 1; COMMIT;
         BEGIN; INSERT INTO t VALUES (4, 'd', NULL, NULL); DELETE FROM t WHERE id = 4; COMMIT;
         INSERT INTO k VALUES ('é', 1, NULL), ('E', 1, NULL); DELETE FROM k WHERE a = 'E';",
    );
    let end = drain(&mut src, &mut dst, &bindings, start.clone());
    for t in ["t", "k"] {
        let q = format!("SELECT * FROM {t}");
        assert_eq!(pg.table_digest("src", &q), pg.table_digest("dst", &q), "{t}");
    }
    assert_eq!(
        pg.scalar_i64("dst", "SELECT count(*) FROM t WHERE length(big) = 160000"),
        1
    );
    assert_eq!(dst.read_checkpoint("p", "@cdc").unwrap(), Some(end.clone()));

    // A crash after the destination commit but before the slot moved: a new reader from the checkpoint releases
    // the slot and sees nothing new. Writes to unpublished tables produce no rows, yet the position moves past
    // them, so the slot does not retain their WAL.
    pg.exec(
        "src",
        "CREATE TABLE unrelated (x int); INSERT INTO unrelated VALUES (1)",
    );
    let mut again = PgSource::new(ep(&pg, "src"));
    let again_b = cdc_bindings(&mut again, &["t", "k"]);
    let b = again.cdc_read(&cdc_cfg(), &again_b, &end, 100).unwrap();
    let lsn = |p: &Position| crate::pgoutput::parse_lsn(p.get("lsn").unwrap().as_str().unwrap()).unwrap();
    assert!(
        b.changes.is_empty() && b.exhausted && lsn(&b.next) > lsn(&end),
        "{:?}",
        b.next
    );

    // The slot never moves past the checkpoint, so an older position means changes were taken elsewhere.
    let e = again.cdc_read(&cdc_cfg(), &again_b, &start, 100).unwrap_err();
    assert_eq!(e.kind, ErrorKind::State, "{e}");

    // A truncate cannot be expressed as row changes.
    pg.exec("src", "TRUNCATE k");
    let e = again.cdc_read(&cdc_cfg(), &again_b, &end, 100).unwrap_err();
    assert_eq!(e.kind, ErrorKind::Schema);
    assert!(e.message.contains("truncated"), "{e}");
    assert!(again.cdc_drop(&cdc_cfg()).unwrap());
    assert!(!again.cdc_drop(&cdc_cfg()).unwrap());
}

#[test]
fn cdc_refuses_what_the_log_cannot_carry() {
    let Some(pg) = PgCluster::start() else { return };
    pg.create_database("src");
    pg.exec(
        "src",
        "CREATE TABLE t (id int PRIMARY KEY, u int NOT NULL UNIQUE, v text);
         CREATE TABLE f (id int NOT NULL UNIQUE, v text);
         CREATE PUBLICATION pub FOR TABLE t;
         CREATE PUBLICATION ins_only FOR TABLE t WITH (publish = 'insert');",
    );
    let mut src = PgSource::new(ep(&pg, "src"));
    // Key other than the replica identity: deletes would carry the wrong columns.
    let mut sc = stream("t");
    sc.key = Some(vec!["u".into()]);
    let e = src.discover(&sc, Mode::Cdc).unwrap_err();
    assert!(e.message.contains("replica identity"), "{e}");
    pg.exec("src", "ALTER TABLE t REPLICA IDENTITY FULL");
    src.discover(&sc, Mode::Cdc).unwrap();
    // No primary key, default identity: nothing identifies deleted rows.
    let mut sf = stream("f");
    sf.key = Some(vec!["id".into()]);
    assert!(src.discover(&sf, Mode::Cdc).is_err());

    let bindings = cdc_bindings(&mut src, &["t"]);
    let mut cfg = cdc_cfg();
    cfg.publication = "missing".into();
    let e = src.cdc_start(&cfg, &bindings, true).unwrap_err();
    assert!(e.message.contains("does not exist") && e.hint.as_deref().unwrap_or("").contains("CREATE PUBLICATION"));
    cfg.publication = "ins_only".into();
    let e = src.cdc_start(&cfg, &bindings, true).unwrap_err();
    assert!(e.message.contains("does not publish"), "{e}");
    pg.exec("src", "CREATE PUBLICATION other FOR TABLE f");
    cfg.publication = "other".into();
    let e = src.cdc_start(&cfg, &bindings, true).unwrap_err();
    assert!(e.message.contains("does not include"), "{e}");
    // A row filter would let the snapshot copy rows the log never reports.
    pg.exec("src", "CREATE PUBLICATION filtered FOR TABLE t WHERE (id > 10)");
    cfg.publication = "filtered".into();
    let e = src.cdc_start(&cfg, &bindings, true).unwrap_err();
    assert!(e.message.contains("filters rows"), "{e}");
}

struct PgFixture<'a> {
    pg: &'a PgCluster,
}

impl syncforge_core::contract::DestinationFixture for PgFixture<'_> {
    fn destination(&mut self) -> Box<dyn Destination> {
        Box::new(PgDestination::new(ep(self.pg, "contract")))
    }
    fn create_table(&mut self, name: &str) {
        self.pg.exec(
            "contract",
            &format!("CREATE TABLE {name} (id bigint PRIMARY KEY, v text NOT NULL, w text)"),
        );
    }
    fn edit_row(&mut self, table: &str, id: i64, v: Option<&str>) {
        let sql = match v {
            Some(v) => format!("UPDATE {table} SET v = {} WHERE id = {id}", quote_literal(v)),
            None => format!("DELETE FROM {table} WHERE id = {id}"),
        };
        self.pg.exec("contract", &sql);
    }
}

#[test]
fn postgres_destination_meets_the_contract() {
    let Some(pg) = PgCluster::start() else { return };
    pg.create_database("contract");
    syncforge_core::contract::destination_suite(&mut PgFixture { pg: &pg });
}
