//! Throwaway PostgreSQL clusters for integration tests (docs/testing.md).
//!
//! Binaries come from `SYNCFORGE_PG_BIN` or `PATH`. Without them a test gets `None` and prints a loud skip notice —
//! unless `SYNCFORGE_REQUIRE_PG=1`, which turns a missing PostgreSQL into a failure (CI sets it). Clusters run with
//! `wal_level = logical` and `track_commit_timestamp = on` so CDC and conflict tests need no special setup.
//! Pattern adapted from Weftcheck's testkit (same author, MIT).

use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

pub struct PgCluster {
    bin: PathBuf,
    dir: tempfile::TempDir,
    port: u16,
}

fn exe(name: &str) -> String {
    if cfg!(windows) {
        format!("{name}.exe")
    } else {
        name.to_string()
    }
}

fn find_bin() -> Option<PathBuf> {
    if let Ok(p) = std::env::var("SYNCFORGE_PG_BIN") {
        let p = PathBuf::from(p);
        return p.join(exe("initdb")).exists().then_some(p);
    }
    std::env::var_os("PATH").and_then(|paths| std::env::split_paths(&paths).find(|p| p.join(exe("initdb")).exists()))
}

pub fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .and_then(|l| l.local_addr())
        .map(|a| a.port())
        .expect("no free port")
}

impl PgCluster {
    /// Starts a fresh cluster, or returns `None` (with a notice) when PostgreSQL is unavailable and not required.
    pub fn start() -> Option<PgCluster> {
        let Some(bin) = find_bin() else {
            if std::env::var("SYNCFORGE_REQUIRE_PG").as_deref() == Ok("1") {
                panic!("SYNCFORGE_REQUIRE_PG=1 but no PostgreSQL binaries found (set SYNCFORGE_PG_BIN)");
            }
            eprintln!("SKIPPED: PostgreSQL binaries not found — set SYNCFORGE_PG_BIN to run this test");
            return None;
        };
        let dir = tempfile::tempdir().expect("tempdir");
        let data = dir.path().join("data");
        let out = Command::new(bin.join(exe("initdb")))
            .arg("-D")
            .arg(&data)
            .args([
                "-U",
                "postgres",
                "-A",
                "trust",
                "-E",
                "UTF8",
                "--no-locale",
                "--no-sync",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .output()
            .expect("run initdb");
        assert!(
            out.status.success(),
            "initdb failed: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let cluster = PgCluster {
            bin,
            dir,
            port: free_port(),
        };
        cluster.pg_ctl_start();
        Some(cluster)
    }

    pub fn data_dir(&self) -> PathBuf {
        self.dir.path().join("data")
    }

    fn pg_ctl_start(&self) {
        let opts = format!(
            "-p {} -c listen_addresses=127.0.0.1 -c unix_socket_directories= -c fsync=off -c max_connections=60 \
             -c wal_level=logical -c max_replication_slots=20 -c max_wal_senders=20 -c track_commit_timestamp=on",
            self.port
        );
        let status = Command::new(self.bin.join(exe("pg_ctl")))
            .arg("-D")
            .arg(self.data_dir())
            .args(["-o", &opts, "-l"])
            .arg(self.dir.path().join("server.log"))
            .args(["-w", "-t", "60", "start"])
            // Never pipe: on Windows the server inherits pg_ctl's handles, so a pipe would never reach EOF.
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .expect("run pg_ctl start");
        assert!(status.success(), "pg_ctl start failed:\n{}", self.log());
    }

    fn pg_ctl_stop(&self, mode: &str) {
        let _ = Command::new(self.bin.join(exe("pg_ctl")))
            .arg("-D")
            .arg(self.data_dir())
            .args(["-m", mode, "-w", "stop"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }

    /// Stops the server abruptly, as a crash would (failure injection).
    pub fn crash(&self) {
        self.pg_ctl_stop("immediate");
    }

    /// Starts the server again after `crash`.
    pub fn restart(&self) {
        self.pg_ctl_start();
    }

    pub fn port(&self) -> u16 {
        self.port
    }

    /// A connection URL as a user would write it in a configuration file.
    pub fn url(&self, db: &str) -> String {
        format!("postgres://postgres@127.0.0.1:{}/{db}", self.port)
    }

    pub fn client(&self, db: &str) -> postgres::Client {
        postgres::Client::connect(
            &format!("host=127.0.0.1 port={} user=postgres dbname={db}", self.port),
            postgres::NoTls,
        )
        .expect("connect to test cluster")
    }

    pub fn create_database(&self, name: &str) {
        self.client("postgres")
            .batch_execute(&format!("CREATE DATABASE \"{name}\""))
            .expect("create database");
    }

    /// Runs SQL in a database (setup and fault injection).
    pub fn exec(&self, db: &str, sql: &str) {
        self.client(db).batch_execute(sql).unwrap_or_else(|e| {
            panic!(
                "SQL failed: {}\n{sql}",
                e.as_db_error().map_or(e.to_string(), |d| d.message().to_string())
            )
        });
    }

    pub fn scalar_i64(&self, db: &str, sql: &str) -> i64 {
        self.client(db).query_one(sql, &[]).expect("query").get(0)
    }

    pub fn scalar_text(&self, db: &str, sql: &str) -> Option<String> {
        self.client(db).query_one(sql, &[]).expect("query").get(0)
    }

    /// An order-independent fingerprint of a query's rows (each row rendered as text), to compare two tables.
    pub fn table_digest(&self, db: &str, query: &str) -> String {
        self.scalar_text(
            db,
            &format!("SELECT coalesce(md5(string_agg(r::text, '|' ORDER BY r::text)), 'empty') FROM ({query}) r"),
        )
        .unwrap()
    }

    /// Creates a login role that must authenticate with SCRAM over TCP (other users keep `trust`).
    pub fn add_password_user(&self, user: &str, password: &str) {
        self.exec(
            "postgres",
            &format!(
                "CREATE ROLE \"{user}\" LOGIN SUPERUSER PASSWORD '{}'",
                password.replace('\'', "''")
            ),
        );
        let hba = self.data_dir().join("pg_hba.conf");
        let old = std::fs::read_to_string(&hba).expect("read pg_hba.conf");
        std::fs::write(&hba, format!("host all {user} 127.0.0.1/32 scram-sha-256\n{old}")).expect("write pg_hba.conf");
        self.exec("postgres", "SELECT pg_reload_conf()");
        std::thread::sleep(std::time::Duration::from_millis(300));
    }

    pub fn log(&self) -> String {
        std::fs::read_to_string(self.dir.path().join("server.log")).unwrap_or_default()
    }

    pub fn bin_dir(&self) -> &Path {
        &self.bin
    }
}

impl Drop for PgCluster {
    fn drop(&mut self) {
        self.pg_ctl_stop("immediate");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cluster_starts_survives_a_crash_and_restarts() {
        let Some(pg) = PgCluster::start() else { return };
        pg.create_database("probe");
        pg.exec("probe", "CREATE TABLE t(x int); INSERT INTO t VALUES (1), (2);");
        assert_eq!(pg.scalar_i64("probe", "SELECT count(*) FROM t"), 2);
        assert_eq!(pg.scalar_text("probe", "SHOW wal_level").as_deref(), Some("logical"));
        pg.crash();
        pg.restart();
        assert_eq!(pg.scalar_i64("probe", "SELECT count(*) FROM t"), 2);
    }
}
