//! End-to-end tests: the real `syncforge` binary against real PostgreSQL clusters, with crash and failure
//! injection (docs/testing.md, failure scenarios F1–F18). Skipped with a notice when PostgreSQL is unavailable;
//! CI sets SYNCFORGE_REQUIRE_PG=1.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use syncforge_testkit::PgCluster;

const CRASH: i32 = 86;

struct Env {
    pg: PgCluster,
    dir: tempfile::TempDir,
}

impl Env {
    fn new() -> Option<Env> {
        let pg = PgCluster::start()?;
        pg.create_database("src");
        pg.create_database("dst");
        Some(Env {
            pg,
            dir: tempfile::tempdir().unwrap(),
        })
    }

    fn config(&self, yaml: &str) -> PathBuf {
        let p = self.dir.path().join("syncforge.yaml");
        let yaml = yaml
            .replace("SRC_URL", &self.pg.url("src"))
            .replace("DST_URL", &self.pg.url("dst"));
        std::fs::write(&p, yaml).unwrap();
        p
    }

    fn state(&self) -> PathBuf {
        self.dir.path().join(".syncforge/state.db")
    }

    fn digest(&self, db: &str, table: &str) -> String {
        self.pg.table_digest(db, &format!("SELECT * FROM {table}"))
    }

    fn assert_equal(&self, table: &str) {
        assert_eq!(self.digest("src", table), self.digest("dst", table), "{table} differs");
    }
}

fn syncforge(cfg: &Path, args: &[&str], failpoint: Option<&str>) -> Output {
    let mut c = Command::new(env!("CARGO_BIN_EXE_syncforge"));
    c.arg("--config").arg(cfg).args(args);
    c.env_remove("SYNCFORGE_FAILPOINT");
    if let Some(f) = failpoint {
        c.env("SYNCFORGE_FAILPOINT", f);
    }
    c.output().expect("run syncforge")
}

fn ok(o: &Output) -> serde_json::Value {
    assert!(
        o.status.success(),
        "syncforge failed ({:?}):\nstdout: {}\nstderr: {}",
        o.status.code(),
        String::from_utf8_lossy(&o.stdout),
        String::from_utf8_lossy(&o.stderr)
    );
    serde_json::from_slice(&o.stdout).unwrap_or(serde_json::Value::Null)
}

fn stderr(o: &Output) -> String {
    String::from_utf8_lossy(&o.stderr).into_owned()
}

const ORDERS: &str = "CREATE TABLE orders (
    id bigint PRIMARY KEY, customer text NOT NULL, total numeric(12,2), status text,
    meta jsonb, updated_at timestamptz NOT NULL DEFAULT now(), deleted_at timestamptz);";

fn seed(env: &Env, n: i64) {
    env.pg.exec("src", ORDERS);
    env.pg.exec("dst", ORDERS);
    env.pg.exec(
        "src",
        &format!(
            "INSERT INTO orders (id, customer, total, status, meta, updated_at)
             SELECT g, 'customer ' || (g % 97), (g * 1.37)::numeric(12,2), CASE WHEN g % 3 = 0 THEN 'paid' END,
                    CASE WHEN g % 5 = 0 THEN jsonb_build_object('g', g) WHEN g % 7 = 0 THEN 'null'::jsonb END,
                    timestamptz '2026-01-01 00:00Z' + make_interval(secs => g)
             FROM generate_series(1, {n}) g"
        ),
    );
}

fn full_cfg(extra: &str) -> String {
    format!(
        "version: 1
pipelines:
  - name: orders
    source: {{ kind: postgres, url: \"SRC_URL\", tls: disable }}
    destination: {{ kind: postgres, url: \"DST_URL\", tls: disable }}
    mode: full
    batch_size: 100
    retry: {{ max_attempts: 4, initial_backoff_ms: 10, max_backoff_ms: 50 }}
{extra}    streams:
      - source: public.orders
"
    )
}

fn incr_cfg(lookback: u64) -> String {
    format!(
        "version: 1
pipelines:
  - name: orders
    source: {{ kind: postgres, url: \"SRC_URL\", tls: disable }}
    destination: {{ kind: postgres, url: \"DST_URL\", tls: disable }}
    mode: incremental
    batch_size: 100
    retry: {{ max_attempts: 4, initial_backoff_ms: 10, max_backoff_ms: 50 }}
    streams:
      - {{ source: public.orders, cursor: updated_at, lookback_secs: {lookback}, soft_delete_column: deleted_at }}
"
    )
}

#[test]
fn full_sync_converges_reconciles_and_is_idempotent() {
    let Some(env) = Env::new() else { return };
    seed(&env, 2500);
    let cfg = env.config(&full_cfg(""));
    let r = ok(&syncforge(&cfg, &["--json", "run"], None));
    assert_eq!(r[0]["status"], "succeeded");
    assert_eq!(r[0]["stats"]["upserted"], 2500);
    env.assert_equal("orders");
    let rec = ok(&syncforge(&cfg, &["--json", "reconcile"], None));
    assert_eq!(rec["consistent"], true);
    assert_eq!(rec["streams"][0]["matching"], 2500);
    // A second full run rewrites nothing (identical rows are skipped).
    let r = ok(&syncforge(&cfg, &["--json", "run"], None));
    assert_eq!(r[0]["stats"]["records_read"], 2500);
    assert_eq!(r[0]["stats"]["upserted"], 0);
}

#[test]
fn reconcile_reports_exact_differences() {
    let Some(env) = Env::new() else { return };
    seed(&env, 300);
    let cfg = env.config(&full_cfg(""));
    ok(&syncforge(&cfg, &["run"], None));
    env.pg.exec(
        "dst",
        "DELETE FROM orders WHERE id = 7; UPDATE orders SET total = 0 WHERE id = 8;
                        INSERT INTO orders (id, customer) VALUES (100000, 'x');",
    );
    let o = syncforge(&cfg, &["--json", "reconcile", "-p", "orders"], None);
    assert_eq!(o.status.code(), Some(3));
    let v: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    let s = &v["streams"][0];
    assert_eq!(
        (
            s["missing_in_destination"].as_u64(),
            s["different"].as_u64(),
            s["extra_in_destination"].as_u64()
        ),
        (Some(1), Some(1), Some(1))
    );
    let samples = s["samples"].to_string();
    for k in ["[7]", "[8]", "[100000]"] {
        assert!(samples.contains(k), "{k} not in {samples}");
    }
}

/// F1/F2/F16: a crash at any step of the batch protocol, then a restart, converges with no duplicates and no lost
/// rows; the crashed run is recorded as failed.
#[test]
fn crash_at_every_protocol_step_then_resume_converges() {
    let Some(env) = Env::new() else { return };
    seed(&env, 1000);
    let cfg = env.config(&full_cfg(""));
    for (i, fp) in [
        "after_read",
        "before_apply",
        "before_commit",
        "after_apply",
        "after_state",
    ]
    .iter()
    .enumerate()
    {
        env.pg
            .exec("dst", "TRUNCATE orders; DROP SCHEMA IF EXISTS syncforge CASCADE;");
        let _ = std::fs::remove_file(env.state());
        let o = syncforge(&cfg, &["run"], Some(&format!("{fp}:exit:{}", 3 + i)));
        assert_eq!(o.status.code(), Some(CRASH), "{fp}: {}", stderr(&o));
        let partial = env.pg.scalar_i64("dst", "SELECT count(*) FROM orders");
        assert!(partial < 1000, "{fp}: the crash happened mid-run");
        let r = ok(&syncforge(&cfg, &["--json", "run"], None));
        assert_eq!(r[0]["status"], "succeeded", "{fp}");
        // Resumed, not restarted: fewer rows read than the table holds (the crash came after some commits).
        assert!(r[0]["stats"]["records_read"].as_u64().unwrap() < 1000 + 100, "{fp}");
        env.assert_equal("orders");
        let hist = ok(&syncforge(&cfg, &["--json", "history"], None));
        assert!(
            hist.as_array()
                .unwrap()
                .iter()
                .any(|h| h["error"].as_str().is_some_and(|e| e.starts_with("abandoned"))),
            "{fp}: the crashed run must be recorded as failed"
        );
    }
}

/// The state store fell behind the destination (crash after commit, before the state write): the destination's
/// checkpoint wins and the state store is repaired — and losing the state file entirely is survivable.
#[test]
fn destination_checkpoint_is_authoritative_over_the_state_store() {
    let Some(env) = Env::new() else { return };
    seed(&env, 1000);
    let cfg = env.config(&full_cfg(""));
    let o = syncforge(&cfg, &["run"], Some("after_apply:exit:4"));
    assert_eq!(o.status.code(), Some(CRASH));
    let r = ok(&syncforge(&cfg, &["--json", "run"], None));
    assert_eq!(r[0]["stats"]["recovered_checkpoints"], 1);
    assert_eq!(
        r[0]["stats"]["records_read"], 600,
        "resumed right after the 4th committed batch"
    );
    env.assert_equal("orders");
    // F11/F12: corrupt state file → named error, untouched; moved aside → history restarts, data does not.
    std::fs::write(
        env.state(),
        b"garbage garbage garbage garbage garbage garbage garbage garbage garbage",
    )
    .unwrap();
    let o = syncforge(&cfg, &["run"], None);
    assert_eq!(o.status.code(), Some(1));
    assert!(
        stderr(&o).contains("not a readable SyncForge state file"),
        "{}",
        stderr(&o)
    );
    std::fs::remove_file(env.state()).unwrap();
    ok(&syncforge(&cfg, &["run"], None));
    env.assert_equal("orders");
}

/// A destination that lost its checkpoint (restored, truncated, replaced) is never silently resynchronized.
#[test]
fn reset_destination_is_detected_and_needs_explicit_resync() {
    let Some(env) = Env::new() else { return };
    seed(&env, 300);
    let cfg = env.config(&incr_cfg(0));
    ok(&syncforge(&cfg, &["run"], None));
    env.pg.exec("dst", "TRUNCATE orders; DROP SCHEMA syncforge CASCADE;");
    let o = syncforge(&cfg, &["run"], None);
    assert_eq!(o.status.code(), Some(1));
    assert!(stderr(&o).contains("--resync"), "{}", stderr(&o));
    ok(&syncforge(&cfg, &["run", "--resync"], None));
    env.assert_equal("orders");
}

#[test]
fn incremental_picks_up_inserts_updates_and_soft_deletes() {
    let Some(env) = Env::new() else { return };
    seed(&env, 500);
    let cfg = env.config(&incr_cfg(300));
    ok(&syncforge(&cfg, &["run"], None));
    env.pg.exec(
        "src",
        "UPDATE orders SET total = total + 1, updated_at = now() WHERE id % 10 = 0;
         INSERT INTO orders (id, customer) VALUES (9001, 'new');
         UPDATE orders SET deleted_at = now(), updated_at = now() WHERE id IN (3, 4);",
    );
    let r = ok(&syncforge(&cfg, &["--json", "run"], None));
    assert_eq!(r[0]["stats"]["deleted"], 2);
    let q = "SELECT * FROM orders WHERE deleted_at IS NULL";
    assert_eq!(
        env.pg.table_digest("src", q),
        env.pg.table_digest("dst", "SELECT * FROM orders")
    );
    // Soft-deleted source rows are not expected in the destination.
    let rec = ok(&syncforge(&cfg, &["--json", "reconcile"], None));
    assert_eq!(rec["consistent"], true, "{rec}");
    assert_eq!(rec["streams"][0]["matching"], 499);
}

/// H2 — the watermark race: a transaction that commits after a later-timestamped row was synchronized is missed
/// without a lookback window, and caught with one. Reconciliation detects the miss.
#[test]
fn late_committing_transaction_needs_the_lookback_window() {
    for (lookback, caught) in [(0u64, false), (300, true)] {
        let Some(env) = Env::new() else { return };
        seed(&env, 10);
        let cfg = env.config(&incr_cfg(lookback));
        ok(&syncforge(&cfg, &["run"], None));
        let mut slow = env.pg.client("src");
        let mut tx = slow.transaction().unwrap();
        // Timestamp taken now, commit later.
        tx.batch_execute("UPDATE orders SET total = 111, updated_at = now() WHERE id = 1")
            .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(50));
        env.pg
            .exec("src", "UPDATE orders SET total = 222, updated_at = now() WHERE id = 2");
        ok(&syncforge(&cfg, &["run"], None));
        tx.commit().unwrap();
        ok(&syncforge(&cfg, &["run"], None));
        let got = env.pg.scalar_text("dst", "SELECT total::text FROM orders WHERE id = 1");
        assert_eq!(got.as_deref() == Some("111.00"), caught, "lookback {lookback}");
        let rec = syncforge(&cfg, &["reconcile", "-p", "orders"], None);
        assert_eq!(
            rec.status.code(),
            Some(if caught { 0 } else { 3 }),
            "lookback {lookback}"
        );
    }
}

/// F9: invalid records — `fail` stops without advancing past them; `dead_letter` isolates exactly the bad rows.
#[test]
fn invalid_records_fail_or_are_dead_lettered() {
    let Some(env) = Env::new() else { return };
    env.pg.exec(
        "src",
        "CREATE TABLE t (id int PRIMARY KEY, code text);
                        INSERT INTO t SELECT g, CASE WHEN g IN (17, 140) THEN 'much too long' ELSE 'ok' END
                        FROM generate_series(1, 200) g;",
    );
    env.pg
        .exec("dst", "CREATE TABLE t (id int PRIMARY KEY, code varchar(5));");
    let base = "version: 1
pipelines:
  - name: p
    source: { kind: postgres, url: \"SRC_URL\", tls: disable }
    destination: { kind: postgres, url: \"DST_URL\", tls: disable }
    mode: full
    batch_size: 50
POLICY    streams: [ { source: t } ]
";
    let cfg = env.config(&base.replace("POLICY", ""));
    let o = syncforge(&cfg, &["run"], None);
    assert_eq!(o.status.code(), Some(1));
    assert!(
        stderr(&o).contains("dead_letter"),
        "the hint names the policy: {}",
        stderr(&o)
    );
    assert!(!stderr(&o).contains("much too long"), "row values must not be logged");
    assert_eq!(
        env.pg.scalar_i64("dst", "SELECT count(*) FROM t"),
        0,
        "nothing past the bad batch"
    );
    let cfg = env.config(&base.replace("POLICY", "    on_invalid: dead_letter\n"));
    let r = ok(&syncforge(&cfg, &["--json", "run"], None));
    assert_eq!(r[0]["stats"]["dead_lettered"], 2);
    assert_eq!(env.pg.scalar_i64("dst", "SELECT count(*) FROM t"), 198);
    let dl = ok(&syncforge(&cfg, &["--json", "dead-letters", "-p", "p"], None));
    let keys: Vec<_> = dl.as_array().unwrap().iter().map(|d| d["key"].to_string()).collect();
    assert!(
        keys.contains(&"[17]".to_string()) && keys.contains(&"[140]".to_string()),
        "{keys:?}"
    );
}

/// F5/F15: transient failures are retried with backoff; exhausted retries fail the run without advancing.
#[test]
fn transient_failures_are_retried() {
    let Some(env) = Env::new() else { return };
    seed(&env, 300);
    let cfg = env.config(&full_cfg(""));
    let r = ok(&syncforge(&cfg, &["--json", "run"], Some("before_apply:error:2")));
    assert_eq!(r[0]["stats"]["retries"], 2);
    env.assert_equal("orders");
    env.pg.exec("dst", "TRUNCATE orders; DROP SCHEMA syncforge CASCADE;");
    std::fs::remove_file(env.state()).unwrap();
    let o = syncforge(&cfg, &["run"], Some("before_apply:error:99"));
    assert_eq!(o.status.code(), Some(1));
    assert_eq!(env.pg.scalar_i64("dst", "SELECT count(*) FROM orders"), 0);
}

/// F3/F4: an unavailable source or destination fails the run cleanly with a connection error; nothing advances.
#[test]
fn unavailable_endpoints_fail_cleanly() {
    let Some(env) = Env::new() else { return };
    seed(&env, 50);
    let dead = format!("postgres://postgres@127.0.0.1:{}/x", syncforge_testkit::free_port());
    for (src, dst) in [(dead.as_str(), "DST_URL"), ("SRC_URL", dead.as_str())] {
        let cfg = env.config(
            &full_cfg("")
                .replace("\"SRC_URL\"", &format!("\"{src}\""))
                .replace("\"DST_URL\"", &format!("\"{dst}\"")),
        );
        let o = syncforge(&cfg, &["--json", "run"], None);
        assert_eq!(o.status.code(), Some(1), "{}", stderr(&o));
        assert!(stderr(&o).contains("connection"), "{}", stderr(&o));
    }
    assert_eq!(env.pg.scalar_i64("dst", "SELECT count(*) FROM orders"), 0);
}

/// F5: the destination connection is killed repeatedly while a run is in progress (network interruption). The
/// runner reconnects, re-takes its lock and still converges.
#[test]
fn killed_connections_mid_run_still_converge() {
    let Some(env) = Env::new() else { return };
    seed(&env, 3000);
    let cfg = env.config(
        &full_cfg("")
            .replace("batch_size: 100", "batch_size: 20")
            .replace("max_attempts: 4", "max_attempts: 30"),
    );
    let mut child = Command::new(env!("CARGO_BIN_EXE_syncforge"))
        .args(["--json", "--config"])
        .arg(&cfg)
        .arg("run")
        .env_remove("SYNCFORGE_FAILPOINT")
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut killer = env.pg.client("postgres");
    let mut killed = 0;
    // Keep killing until the child exits (startup can be slow under load), at most 40 rounds once it connected.
    let mut rounds = 0;
    while rounds < 40 && child.try_wait().unwrap().is_none() {
        std::thread::sleep(std::time::Duration::from_millis(15));
        killed += killer
            .query(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                    WHERE application_name = 'syncforge' AND datname IN ('src', 'dst')",
                &[],
            )
            .unwrap()
            .len();
        rounds += usize::from(killed > 0);
    }
    let out = child.wait_with_output().unwrap();
    let r = ok(&out);
    assert_eq!(r[0]["status"], "succeeded");
    assert!(killed > 0, "the test must actually interrupt connections");
    env.assert_equal("orders");
}

/// I7: a second runner is refused while another holds the pipeline (exit code 4).
#[test]
fn concurrent_runner_is_refused() {
    let Some(env) = Env::new() else { return };
    seed(&env, 10);
    let cfg = env.config(&full_cfg(""));
    let mut holder = env.pg.client("dst");
    holder
        .execute("SELECT pg_advisory_lock(1600082758, hashtext('orders'))", &[])
        .unwrap();
    let o = syncforge(&cfg, &["run"], None);
    assert_eq!(o.status.code(), Some(4), "{}", stderr(&o));
    assert!(stderr(&o).contains("another SyncForge run holds pipeline orders"));
    drop(holder);
    std::thread::sleep(std::time::Duration::from_millis(200));
    ok(&syncforge(&cfg, &["run"], None));
}

/// Full mode with delete_missing removes destination rows whose source rows were deleted (F17).
#[test]
fn full_mode_propagates_deletes_when_asked() {
    let Some(env) = Env::new() else { return };
    seed(&env, 1000);
    let cfg = env.config(&full_cfg("").replace(
        "      - source: public.orders",
        "      - { source: public.orders, delete_missing: true }",
    ));
    ok(&syncforge(&cfg, &["run"], None));
    env.pg.exec("src", "DELETE FROM orders WHERE id % 4 = 0 OR id > 990");
    // A crash in the middle of the delete sweep resumes it.
    let o = syncforge(&cfg, &["run"], Some("after_apply:exit:13"));
    assert_eq!(o.status.code(), Some(CRASH));
    let r = ok(&syncforge(&cfg, &["--json", "run"], None));
    assert!(r[0]["stats"]["deleted"].as_u64().unwrap() > 0);
    env.assert_equal("orders");
}

/// F14/I6: authentication failures are named, not retried, and never print the password.
#[test]
fn credentials_never_leak_and_bad_passwords_fail_fast() {
    let Some(env) = Env::new() else { return };
    seed(&env, 20);
    let secret = "Sup3r-Secret-Pa55";
    env.pg.add_password_user("sync", secret);
    let cfg_text = full_cfg("")
        .replace(
            "\"SRC_URL\", tls: disable",
            "\"SRC_URL\", tls: disable, password_env: SF_TEST_PW",
        )
        .replace("SRC_URL", &env.pg.url("src").replace("postgres@", "sync@"));
    let cfg = env.config(&cfg_text);
    let run = |pw: &str| {
        let mut c = Command::new(env!("CARGO_BIN_EXE_syncforge"));
        c.args(["--log-level", "debug", "--config"])
            .arg(&cfg)
            .arg("run")
            .env("SF_TEST_PW", pw)
            .env_remove("SYNCFORGE_FAILPOINT");
        c.output().unwrap()
    };
    let bad = run("wrong-password");
    assert_eq!(bad.status.code(), Some(1));
    assert!(
        stderr(&bad).contains("auth error") || stderr(&bad).contains("password authentication failed"),
        "{}",
        stderr(&bad)
    );
    assert!(
        !stderr(&bad).contains("retrying"),
        "authentication failures are not retried"
    );
    let good = run(secret);
    assert!(good.status.success(), "{}", stderr(&good));
    env.assert_equal("orders");
    for out in [&bad, &good] {
        let all = format!("{}{}", String::from_utf8_lossy(&out.stdout), stderr(out));
        assert!(
            !all.contains(secret) && !all.contains("wrong-password"),
            "password leaked: {all}"
        );
    }
    let state = std::fs::read(env.state()).unwrap();
    assert!(
        !String::from_utf8_lossy(&state).contains(secret),
        "password in the state file"
    );
}

#[test]
fn invalid_configuration_exits_2_with_every_problem() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("c.yaml");
    std::fs::write(&p, "version: 1\npipelines:\n  - name: a\n    source: { kind: nope }\n    destination: { kind: sqlite }\n    mode: full\n    streams: []\n").unwrap();
    let o = syncforge(&p, &["validate"], None);
    assert_eq!(o.status.code(), Some(2));
    let e = stderr(&o);
    assert!(
        e.contains("unknown connector 'nope'") && e.contains("path: required") && e.contains("at least one stream"),
        "{e}"
    );
}

#[test]
fn postgres_to_sqlite_cross_engine() {
    let Some(env) = Env::new() else { return };
    seed(&env, 700);
    let db = env.dir.path().join("analytics.db");
    rusqlite::Connection::open(&db)
        .unwrap()
        .execute_batch(
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer TEXT NOT NULL, total TEXT, status TEXT, meta TEXT,
                              updated_at TEXT NOT NULL, deleted_at TEXT);",
        )
        .unwrap();
    let cfg = env.config(
        &full_cfg("")
            .replace(
                "destination: { kind: postgres, url: \"DST_URL\", tls: disable }",
                &format!(
                    "destination: {{ kind: sqlite, path: \"{}\" }}",
                    db.display().to_string().replace('\\', "/")
                ),
            )
            .replace(
                "      - source: public.orders",
                "      - { source: public.orders, destination: orders }",
            ),
    );
    let r = ok(&syncforge(&cfg, &["--json", "run"], None));
    assert_eq!(r[0]["stats"]["upserted"], 700);
    let rec = ok(&syncforge(&cfg, &["--json", "reconcile", "-p", "orders"], None));
    assert_eq!(rec["consistent"], true, "{rec}");
    let c = rusqlite::Connection::open(&db).unwrap();
    let total: String = c
        .query_row("SELECT total FROM orders WHERE id = 10", [], |r| r.get(0))
        .unwrap();
    assert_eq!(total, "13.70", "decimals keep their exact text");
    let meta: Option<String> = c
        .query_row("SELECT meta FROM orders WHERE id = 7", [], |r| r.get(0))
        .unwrap();
    assert_eq!(meta.as_deref(), Some("null"), "JSON null stays distinct from SQL NULL");
}

/// F8: the source changes while a full copy is in progress (here: between a crash and the resume). Changes ahead
/// of the copy position are picked up by the resumed run; a change behind it is not (it was already copied) —
/// reconcile names exactly that key, and the next run's new epoch converges.
#[test]
fn source_changes_during_a_full_copy_converge_by_the_next_run() {
    let Some(env) = Env::new() else { return };
    seed(&env, 1000);
    let cfg = env.config(&(full_cfg("") + "        delete_missing: true\n"));
    let o = syncforge(&cfg, &["run"], Some("after_apply:exit:4"));
    assert_eq!(o.status.code(), Some(CRASH));
    env.pg.exec(
        "src",
        "UPDATE orders SET total = -1 WHERE id = 50;   -- behind the copy position
         UPDATE orders SET total = -2 WHERE id = 900;  -- ahead
         DELETE FROM orders WHERE id IN (60, 950);
         INSERT INTO orders (id, customer) VALUES (5000, 'late');",
    );
    ok(&syncforge(&cfg, &["run"], None));
    let o = syncforge(&cfg, &["--json", "reconcile", "-p", "orders"], None);
    assert_eq!(o.status.code(), Some(3), "{}", stderr(&o));
    let v: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    let s = &v["streams"][0];
    assert_eq!(
        (
            s["different"].as_u64(),
            s["missing_in_destination"].as_u64(),
            s["extra_in_destination"].as_u64()
        ),
        (Some(1), Some(0), Some(0)),
        "{s}"
    );
    assert!(s["samples"].to_string().contains("[50]"), "{s}");
    ok(&syncforge(&cfg, &["run"], None));
    env.assert_equal("orders");
}

/// F10: the source schema changes in the middle of a run. The run stops with a schema error naming the problem,
/// nothing is written, the checkpoint stays where it was, and once the destination is adapted the run resumes.
#[test]
fn schema_change_mid_run_stops_cleanly_and_resumes_after_the_fix() {
    let Some(env) = Env::new() else { return };
    seed(&env, 1000);
    let cfg = env.config(&full_cfg(""));
    let o = syncforge(&cfg, &["run"], Some("after_apply:exit:4"));
    assert_eq!(o.status.code(), Some(CRASH));
    env.pg
        .exec("src", "ALTER TABLE orders ADD COLUMN region text DEFAULT 'eu'");
    let before = env.digest("dst", "orders");
    let o = syncforge(&cfg, &["--json", "run"], None);
    assert_eq!(o.status.code(), Some(1));
    assert!(stderr(&o).contains("region"), "{}", stderr(&o));
    assert_eq!(env.digest("dst", "orders"), before, "nothing written");
    env.pg.exec("dst", "ALTER TABLE orders ADD COLUMN region text");
    let r = ok(&syncforge(&cfg, &["--json", "run"], None));
    assert_eq!(
        r[0]["stats"]["records_read"], 600,
        "resumed at the preserved checkpoint"
    );
    // Rows copied before the change still lack `region`; the next full run rewrites them.
    ok(&syncforge(&cfg, &["run"], None));
    env.assert_equal("orders");
}

/// F11: a checkpoint in the destination that SyncForge cannot interpret is refused with a remedy, never guessed.
#[test]
fn malformed_destination_checkpoint_is_refused() {
    let Some(env) = Env::new() else { return };
    seed(&env, 300);
    let cfg = env.config(&full_cfg(""));
    ok(&syncforge(&cfg, &["run"], None));
    for bad in [
        r#"{"phase": "bogus"}"#,
        r#"{"phase": "copy", "epoch": 2, "source": {"after": "not a key"}}"#,
    ] {
        env.pg
            .exec("dst", &format!("UPDATE syncforge.checkpoints SET position = '{bad}'"));
        let o = syncforge(&cfg, &["run"], None);
        assert_eq!(o.status.code(), Some(1), "{bad}: {}", stderr(&o));
        assert!(
            stderr(&o).contains("kind=state") && stderr(&o).contains("--resync"),
            "{bad}: {}",
            stderr(&o)
        );
    }
    ok(&syncforge(&cfg, &["run", "--resync"], None));
    env.assert_equal("orders");
    // Incremental: an uninterpretable cursor is refused the same way (not sent to the database as a bad value).
    let cfg = env.config(&incr_cfg(0));
    ok(&syncforge(&cfg, &["run", "--resync"], None));
    env.pg.exec(
        "dst",
        r#"UPDATE syncforge.checkpoints SET position = '{"cursor": "not a time", "key": null}'"#,
    );
    let o = syncforge(&cfg, &["run"], None);
    assert_eq!(o.status.code(), Some(1), "{}", stderr(&o));
    assert!(
        stderr(&o).contains("kind=state") && stderr(&o).contains("--resync"),
        "{}",
        stderr(&o)
    );
}

/// F12: the state store cannot be created (its directory is a file). The run fails before touching the destination.
#[test]
fn unusable_state_storage_fails_before_any_write() {
    let Some(env) = Env::new() else { return };
    seed(&env, 100);
    std::fs::write(env.dir.path().join("blocker"), b"not a directory").unwrap();
    let cfg = env.config(&full_cfg("").replace("version: 1\n", "version: 1\nstate: blocker/state.db\n"));
    let o = syncforge(&cfg, &["run"], None);
    assert_eq!(o.status.code(), Some(1), "{}", stderr(&o));
    assert!(stderr(&o).contains("state"), "{}", stderr(&o));
    assert_eq!(env.pg.scalar_i64("dst", "SELECT count(*) FROM orders"), 0);
}

/// F15: a statement that exceeds `statement_timeout_secs` (the source table is locked by another session) is a
/// timeout, retried with backoff, and the run completes once the lock is released.
#[test]
fn statement_timeouts_are_retried() {
    let Some(env) = Env::new() else { return };
    seed(&env, 300);
    let cfg = env.config(
        &full_cfg("")
            .replace(
                "source: { kind: postgres, url: \"SRC_URL\", tls: disable }",
                "source: { kind: postgres, url: \"SRC_URL\", tls: disable, statement_timeout_secs: 1 }",
            )
            .replace(
                "retry: { max_attempts: 4, initial_backoff_ms: 10, max_backoff_ms: 50 }",
                "retry: { max_attempts: 10, initial_backoff_ms: 100, max_backoff_ms: 200 }",
            ),
    );
    let mut locker = env.pg.client("src");
    locker
        .batch_execute("BEGIN; LOCK TABLE orders IN ACCESS EXCLUSIVE MODE")
        .unwrap();
    let release = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(2500));
        locker.batch_execute("COMMIT").unwrap();
    });
    let o = syncforge(&cfg, &["--json", "run"], None);
    release.join().unwrap();
    let r = ok(&o);
    assert!(r[0]["stats"]["retries"].as_u64().unwrap() >= 1, "{r}");
    assert!(
        stderr(&o).contains("timeout") || stderr(&o).contains("timed out"),
        "{}",
        stderr(&o)
    );
    env.assert_equal("orders");
}

/// The documented minimum privileges (docs/connectors.md) are enough: a source role with SELECT only, and a
/// destination role with DML only on a pre-created bookkeeping table. Without that table, the error says what to do.
#[test]
fn least_privilege_roles_are_enough() {
    let Some(env) = Env::new() else { return };
    seed(&env, 200);
    for (role, pw) in [("reader", "pw-reader"), ("writer", "pw-writer")] {
        env.pg.add_password_user(role, pw);
        env.pg.exec("postgres", &format!("ALTER ROLE {role} NOSUPERUSER"));
    }
    env.pg.exec("src", "GRANT SELECT ON orders TO reader");
    env.pg
        .exec("dst", "GRANT SELECT, INSERT, UPDATE, DELETE ON orders TO writer");
    let cfg_text = full_cfg("")
        .replace(
            "\"SRC_URL\", tls: disable",
            "\"SRC_URL\", tls: disable, password_env: SF_PW_R",
        )
        .replace(
            "\"DST_URL\", tls: disable",
            "\"DST_URL\", tls: disable, password_env: SF_PW_W",
        )
        .replace("SRC_URL", &env.pg.url("src").replace("postgres@", "reader@"))
        .replace("DST_URL", &env.pg.url("dst").replace("postgres@", "writer@"));
    let cfg = env.config(&cfg_text);
    let run = || {
        Command::new(env!("CARGO_BIN_EXE_syncforge"))
            .arg("--config")
            .arg(&cfg)
            .arg("run")
            .env("SF_PW_R", "pw-reader")
            .env("SF_PW_W", "pw-writer")
            .env_remove("SYNCFORGE_FAILPOINT")
            .output()
            .unwrap()
    };
    let o = run();
    assert_eq!(o.status.code(), Some(1));
    assert!(stderr(&o).contains("syncforge.checkpoints"), "{}", stderr(&o));
    env.pg.exec(
        "dst",
        "CREATE SCHEMA syncforge;
         CREATE TABLE syncforge.checkpoints (pipeline text NOT NULL, scope text NOT NULL, position jsonb NOT NULL,
             updated_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (pipeline, scope));
         GRANT USAGE ON SCHEMA syncforge TO writer;
         GRANT SELECT, INSERT, UPDATE, DELETE ON syncforge.checkpoints TO writer;",
    );
    let o = run();
    assert!(o.status.success(), "{}", stderr(&o));
    env.assert_equal("orders");
}

fn cdc_cfg() -> String {
    "version: 1
pipelines:
  - name: orders
    source: { kind: postgres, url: \"SRC_URL\", tls: disable }
    destination: { kind: postgres, url: \"DST_URL\", tls: disable }
    mode: cdc
    cdc: { publication: sf_pub }
    batch_size: 50
    retry: { max_attempts: 4, initial_backoff_ms: 10, max_backoff_ms: 50 }
    streams:
      - source: public.orders
      - source: public.lines
"
    .to_string()
}

const LINES: &str = "CREATE TABLE lines (order_id bigint, n int, qty int NOT NULL, PRIMARY KEY (order_id, n));";

fn seed_cdc(env: &Env, n: i64) {
    seed(env, n);
    env.pg.exec("src", LINES);
    env.pg.exec("dst", LINES);
    env.pg.exec(
        "src",
        &format!(
            "INSERT INTO lines SELECT g, k, g + k FROM generate_series(1, {n}) g, generate_series(1, 2) k;
             CREATE PUBLICATION sf_pub FOR TABLE orders, lines;"
        ),
    );
}

/// A burst of changes across both tables, some in multi-statement transactions.
fn cdc_changes(env: &Env, round: i64) {
    env.pg.exec(
        "src",
        &format!(
            "UPDATE orders SET total = total + 1, status = 'r{round}' WHERE id % 7 = {m};
             DELETE FROM orders WHERE id = {round} * 3;
             INSERT INTO orders (id, customer) VALUES (100000 + {round}, 'new {round}');
             BEGIN;
               INSERT INTO lines VALUES (100000 + {round}, 1, 5);
               UPDATE lines SET qty = qty * 2 WHERE order_id % 11 = {m};
               DELETE FROM lines WHERE order_id = {round} * 3;
             COMMIT;
             UPDATE orders SET id = 200000 + {round} WHERE id = {round} * 5;",
            m = round % 7
        ),
    );
}

fn assert_cdc_equal(env: &Env) {
    env.assert_equal("orders");
    env.assert_equal("lines");
}

/// F19: CDC — snapshot interrupted by a crash while the source keeps changing, then crashes at every step of
/// the log-apply protocol. Every run after a crash converges to the source.
#[test]
fn cdc_survives_crashes_in_snapshot_and_log_apply() {
    let Some(env) = Env::new() else { return };
    seed_cdc(&env, 400);
    let cfg = env.config(&cdc_cfg());
    // Crash in the middle of the snapshot (third committed page), with source writes before the restart.
    let o = syncforge(&cfg, &["run"], Some("after_apply:exit:3"));
    assert_eq!(o.status.code(), Some(CRASH), "{}", stderr(&o));
    cdc_changes(&env, 1);
    let r = ok(&syncforge(&cfg, &["--json", "run"], None));
    assert_eq!(r[0]["status"], "succeeded", "{r}");
    assert_cdc_equal(&env);
    let mut round = 2;
    for point in [
        "after_read",
        "before_apply",
        "before_commit",
        "after_apply",
        "after_state",
    ] {
        cdc_changes(&env, round);
        let o = syncforge(&cfg, &["run"], Some(&format!("{point}:exit:1")));
        assert_eq!(o.status.code(), Some(CRASH), "{point}: {}", stderr(&o));
        cdc_changes(&env, round + 1);
        let r = ok(&syncforge(&cfg, &["--json", "run"], None));
        assert_eq!(r[0]["status"], "succeeded", "{point}: {r}");
        assert_cdc_equal(&env);
        round += 2;
    }
    // Nothing new: a run reads and applies nothing.
    let r = ok(&syncforge(&cfg, &["--json", "run"], None));
    assert_eq!(r[0]["stats"]["records_read"], 0, "{r}");
    let rec = ok(&syncforge(&cfg, &["--json", "reconcile"], None));
    assert_eq!(rec["consistent"], true, "{rec}");
}

/// The slot is SyncForge's: dropping it is explicit, and a pipeline whose slot vanished refuses to continue
/// (changes in between are lost to it) until --resync takes a new snapshot.
#[test]
fn cdc_lost_slot_is_refused_until_resync() {
    let Some(env) = Env::new() else { return };
    seed_cdc(&env, 50);
    let cfg = env.config(&cdc_cfg());
    ok(&syncforge(&cfg, &["run"], None));
    let o = syncforge(&cfg, &["--json", "drop-slot"], None);
    assert_eq!(ok(&o)["dropped"], true);
    env.pg.exec("src", "UPDATE orders SET total = 0 WHERE id = 1");
    let o = syncforge(&cfg, &["run"], None);
    assert_eq!(o.status.code(), Some(1));
    assert!(
        stderr(&o).contains("replication slot syncforge_orders does not exist"),
        "{}",
        stderr(&o)
    );
    assert!(stderr(&o).contains("--resync"));
    ok(&syncforge(&cfg, &["run", "--resync"], None));
    assert_cdc_equal(&env);
    env.pg.exec("src", "DELETE FROM lines WHERE order_id < 10");
    ok(&syncforge(&cfg, &["run"], None));
    assert_cdc_equal(&env);
    assert_eq!(ok(&syncforge(&cfg, &["--json", "drop-slot"], None))["dropped"], true);
    assert_eq!(
        env.pg.scalar_i64("src", "SELECT count(*) FROM pg_replication_slots"),
        0,
        "no slot left behind"
    );
}

/// Schema evolution: incremental and cdc runs only copy rows that change, so a column added at the source would
/// be missing from every row copied earlier. The stream is refused, with the remedy, until --resync.
#[test]
fn added_source_column_is_never_half_synchronized() {
    for cdc in [false, true] {
        let Some(env) = Env::new() else { return };
        let cfg = if cdc {
            seed_cdc(&env, 60);
            env.config(&cdc_cfg())
        } else {
            seed(&env, 60);
            env.config(&incr_cfg(300))
        };
        ok(&syncforge(&cfg, &["run"], None));
        env.pg
            .exec("src", "ALTER TABLE orders ADD COLUMN region text NOT NULL DEFAULT 'eu'");
        env.pg.exec("dst", "ALTER TABLE orders ADD COLUMN region text");
        env.pg
            .exec("src", "UPDATE orders SET total = 1, updated_at = now() WHERE id = 1");
        let before = env.digest("dst", "orders");
        let o = syncforge(&cfg, &["run"], None);
        assert_eq!(o.status.code(), Some(1), "cdc={cdc}: {}", stderr(&o));
        assert!(
            stderr(&o).contains("region") && stderr(&o).contains("--resync"),
            "{}",
            stderr(&o)
        );
        assert_eq!(env.digest("dst", "orders"), before, "cdc={cdc}: nothing written");
        ok(&syncforge(&cfg, &["run", "--resync"], None));
        env.assert_equal("orders");
        ok(&syncforge(&cfg, &["run"], None));
    }
}

/// Filter, mask and rename in every mode: the destination holds exactly the transformed matching rows, rows that
/// stop matching leave it, reconcile applies the same transform, and a changed transform is never half-applied.
#[test]
fn transforms_filter_mask_and_rename_in_every_mode() {
    for mode in ["full", "incremental", "cdc"] {
        let Some(env) = Env::new() else { return };
        seed(&env, 90);
        env.pg.exec("dst", "DROP TABLE orders");
        env.pg
            .exec("dst", &ORDERS.replace("customer text NOT NULL", "client text NOT NULL"));
        env.pg.exec("src", "CREATE PUBLICATION sf_pub FOR TABLE orders");
        std::fs::write(env.dir.path().join("mask.key"), "synthetic test key\n").unwrap();
        let cfg = |statuses: &str| {
            let (head, stream) = match mode {
                "full" => ("", "delete_missing: true"),
                "incremental" => ("", "cursor: updated_at\n        soft_delete_column: deleted_at"),
                _ => ("    cdc: { publication: sf_pub }\n", ""),
            };
            env.config(&format!(
                "version: 1
pipelines:
  - name: orders
    source: {{ kind: postgres, url: \"SRC_URL\", tls: disable }}
    destination: {{ kind: postgres, url: \"DST_URL\", tls: disable }}
    mode: {mode}
{head}    batch_size: 20
    mask_key_file: mask.key
    streams:
      - source: public.orders
        {stream}
        transform:
          filter: [{{ column: status, in: [{statuses}] }}]
          mask: {{ customer: hash, meta: redact }}
          rename: {{ customer: client }}
"
            ))
        };
        let check = |cfg: &Path, statuses: &str| {
            ok(&syncforge(cfg, &["--json", "reconcile"], None));
            let want = env.pg.scalar_i64(
                "src",
                &format!("SELECT count(*) FROM orders WHERE status IN ({statuses}) AND deleted_at IS NULL"),
            );
            assert_eq!(env.pg.scalar_i64("dst", "SELECT count(*) FROM orders"), want, "{mode}");
            let bad = "SELECT count(*) FROM orders WHERE client !~ '^[0-9a-f]{64}$' OR meta IS NOT NULL";
            assert_eq!(env.pg.scalar_i64("dst", bad), 0, "{mode}: values masked");
        };
        let c = cfg("paid");
        ok(&syncforge(&c, &["run"], None));
        check(&c, "'paid'");
        // A row leaves the filter, another enters it, a matching row changes.
        env.pg.exec(
            "src",
            "UPDATE orders SET status = 'void', updated_at = now() WHERE id = 3;
             UPDATE orders SET status = 'paid', updated_at = now() WHERE id = 4;
             UPDATE orders SET customer = 'renamed', updated_at = now() WHERE id = 6;",
        );
        ok(&syncforge(&c, &["run"], None));
        check(&c, "'paid'");
        // A new transform: full mode rewrites everything; the others refuse until --resync.
        let c = cfg("paid, void");
        if mode != "full" {
            let o = syncforge(&c, &["run"], None);
            assert_eq!(o.status.code(), Some(1), "{mode}: {}", stderr(&o));
            assert!(stderr(&o).contains("transform changed"), "{}", stderr(&o));
            ok(&syncforge(&c, &["run", "--resync"], None));
        } else {
            ok(&syncforge(&c, &["run"], None));
        }
        check(&c, "'paid', 'void'");
    }
}

/// F22: rows edited or deleted in the destination are never overwritten silently under conflict detection.
#[test]
fn destination_edits_are_conflicts_not_silent_overwrites() {
    let Some(env) = Env::new() else { return };
    seed(&env, 50);
    let cfg = |policy: &str| {
        env.config(&format!(
            "version: 1
pipelines:
  - name: orders
    source: {{ kind: postgres, url: \"SRC_URL\", tls: disable }}
    destination: {{ kind: postgres, url: \"DST_URL\", tls: disable }}
    mode: incremental
    batch_size: 20
    streams:
      - {{ source: public.orders, cursor: updated_at, soft_delete_column: deleted_at, on_conflict: {policy} }}
"
        ))
    };
    let c = cfg("fail");
    ok(&syncforge(&c, &["run"], None));
    env.assert_equal("orders");
    // Someone edits row 5 and deletes row 6 in the destination; the source then changes rows 5, 6 and 7.
    env.pg.exec(
        "dst",
        "UPDATE orders SET status = 'hand-fixed' WHERE id = 5; DELETE FROM orders WHERE id = 6;",
    );
    env.pg.exec(
        "src",
        "UPDATE orders SET total = total + 1, updated_at = now() WHERE id IN (5, 6, 7)",
    );
    let edited = env.digest("dst", "orders");
    let o = syncforge(&c, &["run"], None);
    assert_eq!(o.status.code(), Some(1), "{}", stderr(&o));
    assert!(
        stderr(&o).contains("conflict") && !stderr(&o).contains("hand-fixed"),
        "{}",
        stderr(&o)
    );
    assert_eq!(env.digest("dst", "orders"), edited, "fail: nothing overwritten");
    // dead_letter: the conflicting rows are kept and recorded, the rest is applied.
    let c = cfg("dead_letter");
    let r = ok(&syncforge(&c, &["--json", "run"], None));
    assert_eq!(r[0]["stats"]["dead_lettered"], 2, "{r}");
    let fixed = "SELECT count(*) FROM orders WHERE id = 5 AND status = 'hand-fixed'";
    assert_eq!(env.pg.scalar_i64("dst", fixed), 1);
    assert_eq!(env.pg.scalar_i64("dst", "SELECT count(*) FROM orders WHERE id = 6"), 0);
    let row7 = "SELECT total::text FROM orders WHERE id = 7";
    assert_eq!(env.pg.scalar_text("dst", row7), env.pg.scalar_text("src", row7));
    let dl = ok(&syncforge(&c, &["--json", "dead-letters", "-p", "orders"], None));
    let keys: Vec<_> = dl.as_array().unwrap().iter().map(|d| d["key"].to_string()).collect();
    assert_eq!(keys.len(), 2, "{dl}");
    assert!(keys.contains(&"[5]".into()) && keys.contains(&"[6]".into()), "{keys:?}");
    // --resync overwrites deliberately and starts tracking again.
    ok(&syncforge(&c, &["run", "--resync"], None));
    env.assert_equal("orders");
    ok(&syncforge(&c, &["reconcile"], None));
}

/// `doctor` reports problems as findings, all at once, and fails only on what would break a run.
#[test]
fn doctor_reports_source_destination_and_checkpoint_health() {
    let Some(env) = Env::new() else { return };
    seed_cdc(&env, 20);
    let findings = |o: &Output| -> Vec<(String, String)> {
        let v: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
        v[0]["findings"]
            .as_array()
            .unwrap()
            .iter()
            .map(|f| {
                (
                    f["check"].as_str().unwrap().to_string(),
                    f["health"].as_str().unwrap().to_string(),
                )
            })
            .collect()
    };
    let has = |f: &[(String, String)], check: &str, health: &str| {
        assert!(
            f.iter().any(|(c, h)| c.contains(check) && h == health),
            "{check}={health} in {f:?}"
        );
    };
    // Incremental without an index on the cursor: a warning, not a failure.
    let c = env.config(&incr_cfg(0));
    let o = syncforge(&c, &["--json", "doctor"], None);
    assert_eq!(o.status.code(), Some(0), "{}", stderr(&o));
    has(&findings(&o), "cursor index", "warn");
    has(&findings(&o), "destination tables", "ok");
    // CDC before the first run: the slot does not exist yet.
    let c = env.config(&cdc_cfg());
    let f = findings(&syncforge(&c, &["--json", "doctor"], None));
    for check in [
        "wal_level",
        "replication privilege",
        "publication sf_pub",
        "source table public.lines",
    ] {
        has(&f, check, "ok");
    }
    has(&f, "replication slot", "warn");
    ok(&syncforge(&c, &["run"], None));
    let o = syncforge(&c, &["--json", "doctor"], None);
    assert_eq!(o.status.code(), Some(0), "{}", stderr(&o));
    has(&findings(&o), "replication slot", "ok");
    has(&findings(&o), "checkpoint @cdc", "ok");
    // A destination that lost its checkpoint and a broken publication are failures (exit 1), reported together.
    env.pg.exec("dst", "DELETE FROM syncforge.checkpoints");
    env.pg.exec("src", "ALTER PUBLICATION sf_pub DROP TABLE lines");
    let o = syncforge(&c, &["--json", "doctor"], None);
    assert_eq!(o.status.code(), Some(1), "{}", stderr(&o));
    let f = findings(&o);
    has(&f, "publication sf_pub", "fail");
    has(&f, "checkpoint @cdc", "fail");
    let text = syncforge(&c, &["doctor"], None);
    assert!(String::from_utf8_lossy(&text.stdout).contains("FAIL publication sf_pub"));
    ok(&syncforge(&c, &["drop-slot"], None));
}

/// Pre-release review findings R1–R3: what a log or an incremental run cannot repair is refused until --resync.
#[test]
fn unrepairable_changes_are_refused_until_resync() {
    let Some(env) = Env::new() else { return };
    seed_cdc(&env, 30);
    // R1: a stream added to a cdc pipeline after its snapshot would never get its existing rows.
    let one = cdc_cfg().replace("      - source: public.lines\n", "");
    let c = env.config(&one);
    ok(&syncforge(&c, &["run"], None));
    let c = env.config(&cdc_cfg());
    let o = syncforge(&c, &["run"], None);
    assert_eq!(o.status.code(), Some(1), "{}", stderr(&o));
    assert!(stderr(&o).contains("after its snapshot"), "{}", stderr(&o));
    ok(&syncforge(&c, &["run", "--resync"], None));
    env.assert_equal("lines");
    ok(&syncforge(&c, &["drop-slot"], None));

    // R2: a rotated mask key; R3: rows written before the transform was recorded (lost state store).
    let key = env.dir.path().join("mask.key");
    std::fs::write(&key, "key one").unwrap();
    env.pg.exec("dst", "DELETE FROM syncforge.checkpoints");
    let c = env.config(&format!(
        "{}    mask_key_file: mask.key\n",
        incr_cfg(0).replace(
            "soft_delete_column: deleted_at }",
            "soft_delete_column: deleted_at, transform: { mask: { customer: hash } } }"
        )
    ));
    ok(&syncforge(&c, &["run", "--resync"], None));
    std::fs::write(&key, "key two").unwrap();
    let o = syncforge(&c, &["run"], None);
    assert_eq!(o.status.code(), Some(1), "{}", stderr(&o));
    assert!(stderr(&o).contains("transform changed"), "{}", stderr(&o));
    ok(&syncforge(&c, &["run", "--resync"], None));
    std::fs::remove_file(env.state()).unwrap();
    let o = syncforge(&c, &["run"], None);
    assert_eq!(o.status.code(), Some(1), "{}", stderr(&o));
    assert!(stderr(&o).contains("before SyncForge recorded"), "{}", stderr(&o));
    ok(&syncforge(&c, &["run", "--resync"], None));
    ok(&syncforge(&c, &["run"], None));
}

/// v3: streams synchronized concurrently converge like sequential ones, survive a crash, and every stream is
/// fenced by its own lock, so a second runner (or a stale session) can never write a stream a worker is writing.
#[test]
fn parallel_streams_converge_and_are_fenced_per_stream() {
    let Some(env) = Env::new() else { return };
    seed_cdc(&env, 600);
    for db in ["src", "dst"] {
        env.pg.exec(db, "CREATE TABLE orders2 (LIKE orders INCLUDING ALL);");
    }
    env.pg
        .exec("src", "INSERT INTO orders2 SELECT * FROM orders WHERE id % 2 = 0;");
    let streams = "      - { source: public.orders, delete_missing: true }
      - source: public.lines
      - source: public.orders2
";
    let full =
        |par: u32| full_cfg(&format!("    parallelism: {par}\n")).replace("      - source: public.orders\n", streams);
    let c = env.config(&full(3));
    let o = syncforge(&c, &["run"], None);
    ok(&o);
    assert!(stderr(&o).contains("worker=2"), "three workers ran: {}", stderr(&o));
    for t in ["orders", "lines", "orders2"] {
        env.assert_equal(t);
    }

    // A crash in the middle of concurrent batches, while the source changes; the next run converges.
    env.pg
        .exec("dst", "TRUNCATE orders, lines, orders2; DROP SCHEMA syncforge CASCADE;");
    let _ = std::fs::remove_file(env.state());
    let o = syncforge(&c, &["run"], Some("before_commit:exit:7"));
    assert_eq!(o.status.code(), Some(CRASH), "{}", stderr(&o));
    env.pg.exec(
        "src",
        "DELETE FROM orders WHERE id % 10 = 0; UPDATE lines SET qty = qty + 1 WHERE n = 2;",
    );
    // The resumed copy finishes the interrupted one; rows changed behind its position converge on the next run.
    ok(&syncforge(&c, &["run"], None));
    ok(&syncforge(&c, &["run"], None));
    for t in ["orders", "lines", "orders2"] {
        env.assert_equal(t);
    }

    // Fencing: another session holds the lock of one stream. With or without parallelism, that stream is
    // refused and the others still synchronize.
    env.pg.exec(
        "src",
        "UPDATE orders SET total = total + 1; UPDATE orders2 SET total = total + 1;",
    );
    let mut holder = env.pg.client("dst");
    holder
        .execute(
            "SELECT pg_advisory_lock(1600082758, hashtext('orders:public.lines'))",
            &[],
        )
        .unwrap();
    for par in [3, 1] {
        let c = env.config(&full(par));
        let o = syncforge(&c, &["--json", "run"], None);
        assert_eq!(o.status.code(), Some(1), "parallelism {par}: {}", stderr(&o));
        assert!(
            stderr(&o).contains("another SyncForge run is writing stream public.lines of pipeline orders"),
            "parallelism {par}: {}",
            stderr(&o)
        );
        env.assert_equal("orders");
        env.assert_equal("orders2");
    }
    drop(holder);
    std::thread::sleep(std::time::Duration::from_millis(200));
    ok(&syncforge(&env.config(&full(3)), &["run"], None));
    env.assert_equal("lines");

    // Incremental mode, concurrently.
    let incr = incr_cfg(0)
        .replace("    batch_size: 100\n", "    batch_size: 100\n    parallelism: 2\n")
        .replace(
            "      - { source: public.orders,",
            "      - { source: public.orders2, cursor: updated_at, lookback_secs: 0, soft_delete_column: deleted_at }\n      - { source: public.orders,",
        )
        .replace("name: orders", "name: incr");
    let c = env.config(&incr);
    ok(&syncforge(&c, &["run", "--resync"], None));
    env.pg.exec(
        "src",
        "UPDATE orders SET status = 'x', updated_at = now() WHERE id < 50;
         UPDATE orders2 SET status = 'y', updated_at = now() WHERE id < 50;",
    );
    ok(&syncforge(&c, &["run"], None));
    env.assert_equal("orders");
    env.assert_equal("orders2");

    // A destination that applies one stream at a time refuses parallelism instead of pretending.
    let c = env.config(
        &full(2)
            .replace(
                "destination: { kind: postgres, url: \"DST_URL\", tls: disable }",
                "destination: { kind: sqlite, path: p.db }",
            )
            .replace(
                streams,
                "      - source: public.orders\n      - source: public.orders2\n",
            ),
    );
    let o = syncforge(&c, &["run"], None);
    assert_ne!(o.status.code(), Some(0));
    assert!(
        stderr(&o).contains("this destination applies one stream at a time"),
        "{}",
        stderr(&o)
    );

    // Two streams that name the same destination table differently are refused before anything is written.
    let c = env.config(&full(2).replace(
        streams,
        "      - { source: public.orders, destination: orders }\n      - { source: public.orders2, destination: public.orders }\n",
    ));
    let o = syncforge(&c, &["run"], None);
    assert_ne!(o.status.code(), Some(0));
    assert!(stderr(&o).contains("both write destination table"), "{}", stderr(&o));
}

fn bidi_cfg() -> String {
    let pipe = |name: &str, from: &str, to: &str| {
        format!(
            "  - name: {name}
    source: {{ kind: postgres, url: \"{from}\", tls: disable }}
    destination: {{ kind: postgres, url: \"{to}\", tls: disable }}
    mode: cdc
    cdc: {{ publication: sf_pub, slot: sf_{name}, bidirectional: true }}
    batch_size: 50
    streams:
      - source: public.orders
"
        )
    };
    format!(
        "version: 1\npipelines:\n{}{}",
        pipe("a_to_b", "SRC_URL", "DST_URL"),
        pipe("b_to_a", "DST_URL", "SRC_URL")
    )
}

/// Runs both directions and returns the records each read.
fn run_both(cfg: &Path) -> (serde_json::Value, serde_json::Value) {
    let r = ok(&syncforge(cfg, &["--json", "run"], None));
    for p in r.as_array().unwrap() {
        assert_eq!(p["status"], "succeeded", "{r}");
    }
    (r[0]["stats"].clone(), r[1]["stats"].clone())
}

/// F24: bidirectional — two writable databases ("src" = A, "dst" = B) paired by two cdc pipelines. Pairing fills
/// in rows only one side has; concurrent writes converge to the later commit, deletes win, and changes one
/// direction applied are never sent back (no echo).
#[test]
fn bidirectional_pair_converges_without_echo() {
    let Some(env) = Env::new() else { return };
    seed(&env, 200);
    for db in ["src", "dst"] {
        env.pg.exec(db, "CREATE PUBLICATION sf_pub FOR TABLE orders");
    }
    env.pg
        .exec("dst", "INSERT INTO orders (id, customer) VALUES (900001, 'only on B')");
    let cfg = env.config(&bidi_cfg());
    let o = syncforge(&cfg, &["--json", "doctor"], None);
    let doc: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    for check in ["bidirectional", "track_commit_timestamp"] {
        let n = doc
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|p| p["findings"].as_array().unwrap())
            .filter(|f| f["check"].as_str().unwrap().contains(check) && f["health"] == "ok")
            .count();
        assert_eq!(n, 2, "{check} ok for both directions: {doc}");
    }
    let (ab, ba) = run_both(&cfg);
    env.assert_equal("orders");
    assert_eq!(env.pg.scalar_i64("src", "SELECT count(*) FROM orders"), 201);
    assert_eq!(
        (ab["superseded"].as_u64(), ba["superseded"].as_u64()),
        (Some(0), Some(0)),
        "{ab} {ba}"
    );
    // No echo: neither direction reads what the other applied.
    let (ab, ba) = run_both(&cfg);
    assert_eq!(
        (ab["records_read"].as_u64(), ba["records_read"].as_u64()),
        (Some(0), Some(0)),
        "{ab} {ba}"
    );

    // Two changes to one row in consecutive batches: the second committed at A before the first was applied at B,
    // and still applies, because B knows the row was last written by this pipeline.
    env.pg.exec("src", "UPDATE orders SET total = total + 1 WHERE id <= 60");
    env.pg.exec("src", "UPDATE orders SET status = 'second' WHERE id = 1");
    let (ab, _) = run_both(&cfg);
    assert_eq!(ab["batches"].as_u64(), Some(2), "{ab}");
    env.assert_equal("orders");

    // Concurrent writes; every B write commits after the A writes it competes with.
    env.pg.exec(
        "src",
        "UPDATE orders SET status = 'a' WHERE id BETWEEN 1 AND 10;
         DELETE FROM orders WHERE id = 20;
         INSERT INTO orders (id, customer) VALUES (500000, 'A'), (600000, 'only A');",
    );
    env.pg.exec(
        "dst",
        "UPDATE orders SET status = 'b' WHERE id BETWEEN 5 AND 15;
         UPDATE orders SET status = 'b' WHERE id = 20;
         DELETE FROM orders WHERE id = 30;
         INSERT INTO orders (id, customer) VALUES (500000, 'B');",
    );
    env.pg.exec("src", "UPDATE orders SET status = 'late a' WHERE id = 30");
    let (ab, ba) = run_both(&cfg);
    env.assert_equal("orders");
    let status = |id: i64| {
        env.pg
            .scalar_text("src", &format!("SELECT status FROM orders WHERE id = {id}"))
    };
    assert_eq!(status(3).as_deref(), Some("a"));
    assert_eq!(status(7).as_deref(), Some("b"), "the later write wins");
    assert_eq!(status(12).as_deref(), Some("b"));
    let gone = env
        .pg
        .scalar_i64("src", "SELECT count(*) FROM orders WHERE id IN (20, 30)");
    assert_eq!(gone, 0, "a delete wins over a later update");
    assert_eq!(
        env.pg
            .scalar_text("src", "SELECT customer FROM orders WHERE id = 500000")
            .as_deref(),
        Some("B")
    );
    assert_eq!(
        env.pg
            .scalar_i64("dst", "SELECT count(*) FROM orders WHERE id = 600000"),
        1
    );
    // A→B lost 5..10, 30 (update of a row B deleted) and 500000; B→A lost 20 (update of a row A deleted).
    assert_eq!(
        (ab["superseded"].as_u64(), ba["superseded"].as_u64()),
        (Some(8), Some(1)),
        "{ab} {ba}"
    );
    let (ab, ba) = run_both(&cfg);
    assert_eq!(
        (ab["records_read"].as_u64(), ba["records_read"].as_u64()),
        (Some(0), Some(0)),
        "{ab} {ba}"
    );

    // A row B inserts after A→B read it as absent, but before A→B writes it: B's later insert is kept.
    env.pg
        .exec("src", "INSERT INTO orders (id, customer) VALUES (700000, 'A')");
    let mut child = Command::new(env!("CARGO_BIN_EXE_syncforge"))
        .arg("--config")
        .arg(&cfg)
        .args(["--json", "run", "--pipeline", "a_to_b"])
        .env("SYNCFORGE_FAILPOINT", "latest_resolved:pause")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let mut err = std::io::BufReader::new(child.stderr.take().unwrap());
    let mut line = String::new();
    while !line.contains("failpoint latest_resolved: paused") {
        line.clear();
        let n = std::io::BufRead::read_line(&mut err, &mut line).unwrap();
        assert!(n > 0, "the run ended before reaching the failpoint");
    }
    env.pg
        .exec("dst", "INSERT INTO orders (id, customer) VALUES (700000, 'B')");
    // The paused run is writing under its origin; doctor still checks the pipeline without a false failure.
    let o = syncforge(&cfg, &["--json", "doctor"], None);
    let doc: serde_json::Value = serde_json::from_slice(&o.stdout).unwrap();
    assert!(
        doc.as_array()
            .unwrap()
            .iter()
            .flat_map(|p| p["findings"].as_array().unwrap())
            .all(|f| f["health"] != "fail"),
        "{doc}"
    );
    drop(child.stdin.take());
    let o = child.wait_with_output().unwrap();
    let r = ok(&o);
    assert_eq!(r[0]["stats"]["superseded"], 1, "{r}");
    run_both(&cfg);
    env.assert_equal("orders");
    assert_eq!(
        env.pg
            .scalar_text("src", "SELECT customer FROM orders WHERE id = 700000")
            .as_deref(),
        Some("B")
    );

    // One-way policies on the same pair are refused where they cannot work.
    let sqlite = env.dir.path().join("d.db").display().to_string().replace('\\', "/");
    let c = env.config(&format!(
        "version: 1
pipelines:
  - name: to_sqlite
    source: {{ kind: postgres, url: \"SRC_URL\", tls: disable }}
    destination: {{ kind: sqlite, path: \"{sqlite}\" }}
    mode: cdc
    cdc: {{ publication: sf_pub, slot: sf_lite }}
    streams:
      - {{ source: public.orders, on_conflict: latest }}
"
    ));
    let o = syncforge(&c, &["run"], None);
    assert_ne!(o.status.code(), Some(0));
    assert!(
        stderr(&o).contains("cannot resolve conflicts by commit time"),
        "{}",
        stderr(&o)
    );
}

/// A minimal HTTP/1.1 client: one request per connection. Returns the status code and body.
fn http(port: u16, method: &str, path: &str, token: Option<&str>) -> (u16, String) {
    use std::io::{Read, Write};
    let mut s = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
    s.set_read_timeout(Some(std::time::Duration::from_secs(30))).unwrap();
    let auth = token
        .map(|t| format!("Authorization: Bearer {t}\r\n"))
        .unwrap_or_default();
    write!(
        s,
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\n{auth}Content-Length: 0\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut resp = String::new();
    s.read_to_string(&mut resp).unwrap();
    let code = resp.split(' ').nth(1).and_then(|c| c.parse().ok()).unwrap_or(0);
    let body = resp
        .split_once("\r\n\r\n")
        .map(|(_, b)| b.to_string())
        .unwrap_or_default();
    (code, body)
}

struct KillOnDrop(std::process::Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// F25: the management API — refuses to expose its token on the network, refuses requests without the token,
/// starts runs that synchronize like `syncforge run`, and reports them in history and metrics.
#[test]
fn management_api_runs_reports_and_requires_its_token() {
    let Some(env) = Env::new() else { return };
    seed(&env, 300);
    let cfg = env.config(&full_cfg(""));
    let token = "test-token-0123456789abcdef";
    let serve = |listen: &str, token: &str| {
        let mut c = Command::new(env!("CARGO_BIN_EXE_syncforge"));
        c.arg("--config")
            .arg(&cfg)
            .args(["serve", "--listen", listen, "--token-env", "SF_API_TOKEN"])
            .env("SF_API_TOKEN", token);
        c
    };
    let o = serve("0.0.0.0:7979", token).output().unwrap();
    assert_eq!(o.status.code(), Some(2));
    assert!(
        stderr(&o).contains("refusing to serve on 0.0.0.0:7979"),
        "{}",
        stderr(&o)
    );
    let o = serve("127.0.0.1:7979", "short").output().unwrap();
    assert_eq!(o.status.code(), Some(2));
    assert!(stderr(&o).contains("at least 16 characters"), "{}", stderr(&o));

    let port = syncforge_testkit::free_port();
    let _server = KillOnDrop(
        serve(&format!("127.0.0.1:{port}"), token)
            .stderr(std::process::Stdio::null())
            .spawn()
            .unwrap(),
    );
    let start = std::time::Instant::now();
    while std::net::TcpStream::connect(("127.0.0.1", port)).is_err() {
        assert!(start.elapsed().as_secs() < 30, "server did not start");
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert_eq!(http(port, "GET", "/healthz", None).0, 200);
    assert_eq!(http(port, "GET", "/v1/pipelines", None).0, 401);
    assert_eq!(
        http(port, "GET", "/v1/pipelines", Some("test-token-0123456789abcdeX")).0,
        401
    );
    assert_eq!(http(port, "GET", "/metrics", None).0, 401);
    assert_eq!(http(port, "POST", "/v1/pipelines/nope/runs", Some(token)).0, 404);
    assert_eq!(
        http(port, "GET", "/v1/pipelines/orders/runs?limit=0", Some(token)).0,
        400
    );

    let (code, body) = http(port, "POST", "/v1/pipelines/orders/runs", Some(token));
    assert_eq!(code, 202, "{body}");
    let runs = loop {
        let (code, body) = http(port, "GET", "/v1/pipelines/orders/runs?limit=5", Some(token));
        assert_eq!(code, 200, "{body}");
        let runs: serde_json::Value = serde_json::from_str(&body).unwrap();
        if runs[0]["status"] == "succeeded" {
            break runs;
        }
        assert!(runs[0]["status"] != "failed", "{runs}");
        assert!(start.elapsed().as_secs() < 60, "run did not finish: {runs}");
        std::thread::sleep(std::time::Duration::from_millis(100));
    };
    assert_eq!(runs[0]["stats"]["upserted"], 300, "{runs}");
    env.assert_equal("orders");

    let (code, body) = http(port, "GET", "/v1/pipelines", Some(token));
    assert_eq!(code, 200);
    let p: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(p[0]["name"], "orders");
    assert_eq!(p[0]["last_run"]["status"], "succeeded", "{p}");
    let (code, metrics) = http(port, "GET", "/metrics", Some(token));
    assert_eq!(code, 200);
    for line in [
        "syncforge_last_run_succeeded{pipeline=\"orders\"} 1",
        "syncforge_last_run_rows{pipeline=\"orders\",kind=\"upserted\"} 300",
        "syncforge_pipeline_running{pipeline=\"orders\"} 0",
        "# TYPE syncforge_last_success_timestamp_seconds gauge",
    ] {
        assert!(metrics.contains(line), "{line} in\n{metrics}");
    }
    assert_eq!(
        http(port, "GET", "/v1/pipelines/orders/dead-letters", Some(token)).1,
        "[]"
    );
}
