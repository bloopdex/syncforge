//! Reproducible benchmarks (docs/benchmarks.md). Starts a throwaway PostgreSQL cluster (SYNCFORGE_PG_BIN), seeds
//! synthetic data, runs the engine in-process and prints one JSON object per scenario.
//!
//! Usage: `cargo run --release -p syncforge-bench -- [rows] [scenario,...]`

use serde_json::json;
use std::time::{Duration, Instant};
use syncforge_core::config::{CdcConfig, Endpoint, Mode, OnConflict, PipelineConfig, StreamConfig, TlsMode};
use syncforge_core::connector::{Destination, Source, StreamBinding};
use syncforge_core::engine::{Engine, RunOptions};
use syncforge_core::log::{Format, Level, Logger};
use syncforge_core::reconcile::{OrderedScan, compare};
use syncforge_postgres::{PgDestination, PgSource};
use syncforge_state::SqliteState;
use syncforge_testkit::PgCluster;

fn pg_ep(url: String) -> Endpoint {
    let mut e = Endpoint::new("postgres");
    e.url = Some(url);
    e.tls = TlsMode::Disable;
    e.statement_timeout = Duration::from_secs(3600);
    e
}

fn stream(src: &str, dst: &str, cursor: Option<&str>) -> StreamConfig {
    let mut s = StreamConfig::new(src);
    s.destination = dst.into();
    s.cursor = cursor.map(String::from);
    s.lookback = Some(Duration::ZERO);
    s
}

fn pipeline(name: &str, src: Endpoint, dst: Endpoint, mode: Mode, batch: usize, s: StreamConfig) -> PipelineConfig {
    let mut p = PipelineConfig::new(name, src, dst, mode, vec![s]);
    p.batch_size = batch;
    p
}

struct Bench {
    pg: PgCluster,
    dir: tempfile::TempDir,
    log: Logger,
}

impl Bench {
    fn run(&self, p: &PipelineConfig, dst: &mut dyn Destination) -> (Duration, serde_json::Value) {
        let mut src = PgSource::new(p.source.clone());
        let mut state = SqliteState::open(&self.dir.path().join("state.db")).unwrap();
        // Workers of `parallelism` above 1 (the PostgreSQL scenarios only).
        let workers = || -> syncforge_core::Result<(Box<dyn Source>, Box<dyn Destination>)> {
            Ok((
                Box::new(PgSource::new(p.source.clone())),
                Box::new(PgDestination::new(p.destination.clone())),
            ))
        };
        let t = Instant::now();
        let r = Engine::new(p, &mut src, dst, &mut state, self.log.clone())
            .with_workers(&workers)
            .run(RunOptions::default())
            .unwrap();
        let el = t.elapsed();
        assert!(r.error.is_none(), "benchmark run failed: {:?}", r.error);
        (el, serde_json::to_value(&r.stats).unwrap())
    }

    fn pg_run(&self, p: &PipelineConfig) -> (Duration, serde_json::Value) {
        let mut d = PgDestination::new(p.destination.clone());
        self.run(p, &mut d)
    }
}

fn report(scenario: &str, rows: u64, el: Duration, extra: serde_json::Value) {
    let secs = el.as_secs_f64();
    println!(
        "{}",
        json!({"scenario": scenario, "rows": rows, "seconds": (secs * 1000.0).round() / 1000.0,
               "rows_per_sec": if secs > 0.0 { (rows as f64 / secs).round() } else { 0.0 }, "detail": extra})
    );
}

const DDL: &str =
    "CREATE TABLE IF NOT EXISTS orders (id bigint PRIMARY KEY, customer text NOT NULL, total numeric(12,2),
    status text, meta jsonb, updated_at timestamptz NOT NULL);
    CREATE INDEX IF NOT EXISTS orders_updated ON orders (updated_at, id);
    CREATE TABLE IF NOT EXISTS accounts (email text PRIMARY KEY, name text, balance numeric(14,2));";

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let n: u64 = args.get(1).and_then(|a| a.parse().ok()).unwrap_or(100_000);
    let only: Option<Vec<String>> = args.get(2).map(|s| s.split(',').map(String::from).collect());
    let want = |s: &str| only.as_ref().is_none_or(|o| o.iter().any(|x| x == s));
    let pg = PgCluster::start().expect("benchmarks need PostgreSQL: set SYNCFORGE_PG_BIN");
    pg.create_database("src");
    pg.create_database("dst");
    pg.exec("src", DDL);
    pg.exec("dst", DDL);
    let seed = Instant::now();
    pg.exec(
        "src",
        &format!(
            "INSERT INTO orders SELECT g, 'customer ' || (g % 997), (g * 1.37)::numeric(12,2),
               CASE WHEN g % 3 = 0 THEN 'paid' ELSE 'open' END, jsonb_build_object('g', g, 'tags', jsonb_build_array('a', 'b')),
               timestamptz '2026-01-01Z' + make_interval(secs => g) FROM generate_series(1, {n}) g;
             INSERT INTO accounts SELECT 'user' || g || '@example.com', 'Name ' || g, g * 0.5 FROM generate_series(1, {n}) g;
             ANALYZE;"
        ),
    );
    eprintln!("seeded {n} rows x 2 tables in {:?}", seed.elapsed());
    let b = Bench {
        pg,
        dir: tempfile::tempdir().unwrap(),
        log: Logger::new(Format::Text, Level::Warn),
    };
    let src = pg_ep(b.pg.url("src"));
    let dst = pg_ep(b.pg.url("dst"));
    println!(
        "{}",
        json!({"environment": {"os": std::env::consts::OS, "arch": std::env::consts::ARCH,
            "postgres": b.pg.scalar_text("postgres", "SELECT version()"), "rows": n,
            "note": "source and destination databases share one local cluster (fsync=off); see docs/benchmarks.md"}})
    );

    if want("full_pg_pg") {
        let p = pipeline(
            "full",
            src.clone(),
            dst.clone(),
            Mode::Full,
            1000,
            stream("orders", "orders", None),
        );
        let (el, st) = b.pg_run(&p);
        report("full_pg_pg_initial", n, el, st);
        let (el, st) = b.pg_run(&p);
        report("full_pg_pg_unchanged_rerun", n, el, st);
    }
    if want("batch_sizes") {
        for bs in [100, 1000, 5000] {
            b.pg.exec("dst", "TRUNCATE orders; DELETE FROM syncforge.checkpoints;");
            let p = pipeline(
                &format!("bs{bs}"),
                src.clone(),
                dst.clone(),
                Mode::Full,
                bs,
                stream("orders", "orders", None),
            );
            let (el, st) = b.pg_run(&p);
            report(&format!("full_pg_pg_batch_{bs}"), n, el, st);
        }
    }
    if want("text_keys") {
        let p = pipeline(
            "text",
            src.clone(),
            dst.clone(),
            Mode::Full,
            1000,
            stream("accounts", "accounts", None),
        );
        let (el, st) = b.pg_run(&p);
        report("full_pg_pg_text_key", n, el, st);
    }
    if want("incremental") {
        b.pg.exec("dst", "TRUNCATE orders;");
        let p = pipeline(
            "incr",
            src.clone(),
            dst.clone(),
            Mode::Incremental,
            1000,
            stream("orders", "orders", Some("updated_at")),
        );
        let (el, st) = b.pg_run(&p);
        report("incremental_initial", n, el, st);
        let changed = (n / 100).max(1);
        b.pg.exec(
            "src",
            &format!("UPDATE orders SET total = total + 1, updated_at = now() WHERE id <= {changed}"),
        );
        let (el, st) = b.pg_run(&p);
        report("incremental_1pct_changed", changed, el, st);
        let (el, st) = b.pg_run(&p);
        report("incremental_no_change", 0, el, st);
    }
    if want("conflicts") {
        // Same copy with and without conflict detection (ADR-009: one locked lookup and one bookkeeping row per row).
        for (name, policy) in [("overwrite", OnConflict::Overwrite), ("detect", OnConflict::Fail)] {
            b.pg.exec("dst", "TRUNCATE orders;");
            let mut s = stream("orders", "orders", None);
            s.on_conflict = policy;
            let p = pipeline(
                &format!("conflict_{name}"),
                src.clone(),
                dst.clone(),
                Mode::Full,
                1000,
                s,
            );
            let (el, st) = b.pg_run(&p);
            report(&format!("conflicts_{name}_initial"), n, el, st);
            let (el, st) = b.pg_run(&p);
            report(&format!("conflicts_{name}_unchanged_rerun"), n, el, st);
        }
    }
    if want("cdc") {
        b.pg.exec("dst", "TRUNCATE orders;");
        b.pg.exec("src", "CREATE PUBLICATION bench_pub FOR TABLE orders;");
        let mut p = pipeline(
            "cdc",
            src.clone(),
            dst.clone(),
            Mode::Cdc,
            1000,
            stream("orders", "orders", None),
        );
        p.streams[0].lookback = None;
        p.cdc = Some(CdcConfig::new("bench_pub", "bench_slot"));
        let (el, st) = b.pg_run(&p);
        report("cdc_snapshot", n, el, st);
        let changed = (n / 100).max(1);
        b.pg.exec(
            "src",
            &format!("UPDATE orders SET total = total + 1 WHERE id <= {changed}"),
        );
        let (el, st) = b.pg_run(&p);
        report("cdc_1pct_changed_one_txn", changed, el, st);
        for i in 0..changed.min(1000) {
            b.pg.exec(
                "src",
                &format!("UPDATE orders SET total = total + 1 WHERE id = {}", i + 1),
            );
        }
        let (el, st) = b.pg_run(&p);
        report("cdc_single_row_txns", changed.min(1000), el, st);
        let (el, st) = b.pg_run(&p);
        report("cdc_no_change", 0, el, st);
        let mut s = PgSource::new(p.source.clone());
        s.cdc_drop(p.cdc.as_ref().unwrap()).unwrap();
    }
    if want("latest") {
        // CDC applied under `on_conflict: latest` (ADR-011): each segment's rows are locked and their last writer read.
        b.pg.exec("dst", "TRUNCATE orders;");
        b.pg.exec("src", "CREATE PUBLICATION latest_pub FOR TABLE orders;");
        let mut s = stream("orders", "orders", None);
        s.lookback = None;
        s.on_conflict = OnConflict::Latest;
        let mut p = pipeline("latest", src.clone(), dst.clone(), Mode::Cdc, 1000, s);
        p.cdc = Some(CdcConfig::new("latest_pub", "latest_slot"));
        let (el, st) = b.pg_run(&p);
        report("cdc_latest_snapshot", n, el, st);
        let changed = (n / 100).max(1);
        b.pg.exec(
            "src",
            &format!("UPDATE orders SET total = total + 1 WHERE id <= {changed}"),
        );
        let (el, st) = b.pg_run(&p);
        report("cdc_latest_1pct_changed_one_txn", changed, el, st);
        let mut s = PgSource::new(p.source.clone());
        s.cdc_drop(p.cdc.as_ref().unwrap()).unwrap();
    }
    if want("reconcile") {
        let p = pipeline(
            "full",
            src.clone(),
            dst.clone(),
            Mode::Full,
            1000,
            stream("orders", "orders", None),
        );
        let mut s = PgSource::new(src.clone());
        let mut d = PgDestination::new(dst.clone());
        let schema = s.discover(&p.streams[0], Mode::Full).unwrap();
        let bind = StreamBinding::new(0, p.streams[0].clone(), schema);
        d.prepare("full", std::slice::from_ref(&bind)).unwrap();
        let t = Instant::now();
        let mut ss = OrderedScan::new("source", &bind, 5000, None, |a, k| s.scan(&bind, a, k));
        let mut ds = OrderedScan::new("destination", &bind, 5000, None, |a, k| d.scan(&bind, a, k));
        let rep = compare(&mut ss, &mut ds, &bind, &Default::default(), |_, _| Ok(())).unwrap();
        report("reconcile_pg_pg", n, t.elapsed(), serde_json::to_value(&rep).unwrap());
    }
    if want("sqlite") {
        let path = b.dir.path().join("dst.db");
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch(
                "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer TEXT NOT NULL, total TEXT, status TEXT,
                 meta TEXT, updated_at TEXT NOT NULL)",
            )
            .unwrap();
        let mut sq = pg_ep(String::new());
        sq.kind = "sqlite".into();
        sq.url = None;
        sq.path = Some(path);
        let p = pipeline(
            "sqlite",
            src.clone(),
            sq.clone(),
            Mode::Full,
            1000,
            stream("orders", "orders", None),
        );
        let mut d = syncforge_sqlite::SqliteDestination::new(&sq).unwrap();
        let (el, st) = b.run(&p, &mut d);
        report("full_pg_sqlite", n, el, st);
    }
    if want("headroom") {
        // v3 decision data (docs/benchmarks.md): how much of a copy is reading, and do concurrent streams scale?
        let p = pipeline(
            "headroom",
            src.clone(),
            dst.clone(),
            Mode::Full,
            1000,
            stream("orders", "orders", None),
        );
        let mut s = PgSource::new(src.clone());
        let schema = s.discover(&p.streams[0], Mode::Full).unwrap();
        let bind = StreamBinding::new(0, p.streams[0].clone(), schema);
        let t = Instant::now();
        let mut ss = OrderedScan::new("source", &bind, 1000, None, |a, k| s.scan(&bind, a, k));
        let mut rows = 0u64;
        while ss.next_record().unwrap().is_some() {
            rows += 1;
        }
        report("headroom_source_scan_only", rows, t.elapsed(), json!({}));
        b.pg.exec("dst", "TRUNCATE orders;");
        let (el, st) = b.pg_run(&p);
        report("headroom_full_copy", n, el, st);

        const K: usize = 4;
        for i in 0..K {
            b.pg.exec(
                "src",
                &format!(
                    "CREATE TABLE orders_{i} AS SELECT * FROM orders; ALTER TABLE orders_{i} ADD PRIMARY KEY (id);"
                ),
            );
            b.pg.exec("dst", &format!("CREATE TABLE orders_{i} (LIKE orders INCLUDING ALL);"));
        }
        // Settle autovacuum's work on the new tables first, so it does not land inside one variant only.
        b.pg.exec("src", "VACUUM ANALYZE;");
        let table = |i: usize| stream(&format!("orders_{i}"), &format!("orders_{i}"), None);
        let fresh = || {
            for i in 0..K {
                b.pg.exec("dst", &format!("TRUNCATE orders_{i};"));
            }
            b.pg.exec("dst", "VACUUM ANALYZE;");
        };
        for round in 0..2 {
            fresh();
            let t = Instant::now();
            for i in 0..K {
                b.pg_run(&pipeline(
                    &format!("one{i}r{round}"),
                    src.clone(),
                    dst.clone(),
                    Mode::Full,
                    1000,
                    table(i),
                ));
            }
            report("headroom_4_pipelines_in_series", n * K as u64, t.elapsed(), json!({}));
            fresh();
            let mut seq = pipeline(
                &format!("seq_r{round}"),
                src.clone(),
                dst.clone(),
                Mode::Full,
                1000,
                table(0),
            );
            seq.streams = (0..K).map(table).collect();
            let (el, st) = b.pg_run(&seq);
            report("headroom_4_streams_one_pipeline", n * K as u64, el, st);
            fresh();
            seq.name = format!("par_r{round}");
            seq.parallelism = K;
            let (el, st) = b.pg_run(&seq);
            report("headroom_4_streams_parallelism_4", n * K as u64, el, st);
            fresh();
            let t = Instant::now();
            std::thread::scope(|sc| {
                for i in 0..K {
                    let p = pipeline(
                        &format!("par{i}r{round}"),
                        src.clone(),
                        dst.clone(),
                        Mode::Full,
                        1000,
                        table(i),
                    );
                    let (path, log) = (b.dir.path().join(format!("par{i}.db")), b.log.clone());
                    sc.spawn(move || {
                        let (mut s, mut d) = (
                            PgSource::new(p.source.clone()),
                            PgDestination::new(p.destination.clone()),
                        );
                        let mut state = SqliteState::open(&path).unwrap();
                        let r = Engine::new(&p, &mut s, &mut d, &mut state, log)
                            .run(RunOptions::default())
                            .unwrap();
                        assert!(r.error.is_none(), "{:?}", r.error);
                    });
                }
            });
            let cpus = std::thread::available_parallelism().map_or(0, |c| c.get());
            report(
                "headroom_4_pipelines_concurrent",
                n * K as u64,
                t.elapsed(),
                json!({"threads": K, "cpus": cpus}),
            );
        }
    }
    if want("partition") {
        // Would copying one large table as concurrent key ranges help (v3 "partitioned snapshots")? Simulated with
        // one source table per key range, all written into the same destination table by concurrent pipelines.
        const K: u64 = 4;
        b.pg.exec(
            "src",
            "CREATE TABLE part_whole AS SELECT * FROM orders; ALTER TABLE part_whole ADD PRIMARY KEY (id);",
        );
        for i in 0..K {
            b.pg.exec(
                "src",
                &format!(
                    "CREATE TABLE part_{i} AS SELECT * FROM orders WHERE (id - 1) * {K} / {n} = {i};
                     ALTER TABLE part_{i} ADD PRIMARY KEY (id);"
                ),
            );
        }
        b.pg.exec("src", "VACUUM ANALYZE;");
        b.pg.exec("dst", "CREATE TABLE part_all (LIKE orders INCLUDING ALL);");
        for round in 0..2 {
            b.pg.exec("dst", "TRUNCATE part_all;");
            b.pg.exec("dst", "VACUUM ANALYZE part_all;");
            let p = pipeline(
                &format!("whole{round}"),
                src.clone(),
                dst.clone(),
                Mode::Full,
                1000,
                stream("part_whole", "part_all", None),
            );
            let (el, st) = b.pg_run(&p);
            report("partition_one_stream", n, el, st);
            b.pg.exec("dst", "TRUNCATE part_all;");
            b.pg.exec("dst", "VACUUM ANALYZE part_all;");
            let t = Instant::now();
            std::thread::scope(|sc| {
                for i in 0..K {
                    let p = pipeline(
                        &format!("rng{i}r{round}"),
                        src.clone(),
                        dst.clone(),
                        Mode::Full,
                        1000,
                        stream(&format!("part_{i}"), "part_all", None),
                    );
                    let (path, log) = (b.dir.path().join(format!("rng{i}.db")), b.log.clone());
                    sc.spawn(move || {
                        let (mut s, mut d) = (
                            PgSource::new(p.source.clone()),
                            PgDestination::new(p.destination.clone()),
                        );
                        let mut state = SqliteState::open(&path).unwrap();
                        let r = Engine::new(&p, &mut s, &mut d, &mut state, log)
                            .run(RunOptions::default())
                            .unwrap();
                        assert!(r.error.is_none(), "{:?}", r.error);
                    });
                }
            });
            assert_eq!(b.pg.scalar_i64("dst", "SELECT count(*) FROM part_all"), n as i64);
            report("partition_4_ranges_concurrent", n, t.elapsed(), json!({"ranges": K}));
        }
    }
}
