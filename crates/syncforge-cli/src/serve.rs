//! `syncforge serve`: the management API (ADR-012, docs/api.md). A bearer token guards every endpoint except
//! `/healthz`. Runs go through the same path as `syncforge run`, and every answer is read from the state store, so
//! the API agrees with `history` and keeps working across restarts.

use crate::{VERSION, dead_letter_json, run_json, run_pipeline};
use serde_json::json;
use std::collections::HashSet;
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use syncforge_core::config::Config;
use syncforge_core::log::{Logger, rfc3339_to_unix};
use syncforge_core::secret::Secret;
use syncforge_core::{Error, Result};
use syncforge_state::{RunRow, SqliteState};
use tiny_http::{Header, Method, Request, Response, Server};

pub struct Options {
    pub listen: SocketAddr,
    pub every: Option<Duration>,
    pub token: Secret,
    pub allow_remote_plaintext: bool,
}

struct Shared {
    cfg: Config,
    log: Logger,
    token: Secret,
    /// Pipelines with a run in progress in this process.
    running: Mutex<HashSet<String>>,
    /// One connection for every request: opening the store runs its integrity check.
    state: Mutex<SqliteState>,
}

/// A pipeline marked as running until dropped, also when the run panics.
struct Claim {
    shared: Arc<Shared>,
    name: String,
}

impl Drop for Claim {
    fn drop(&mut self) {
        self.shared
            .running
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.name);
    }
}

fn claim(shared: &Arc<Shared>, name: &str) -> Option<Claim> {
    let mut running = shared.running.lock().unwrap_or_else(PoisonError::into_inner);
    running.insert(name.to_string()).then(|| Claim {
        shared: Arc::clone(shared),
        name: name.to_string(),
    })
}

/// Runs a claimed pipeline. The outcome is recorded in the state store like any run; only a run that could not
/// start (no state store, an unknown connector) is logged here.
fn run_claimed(c: Claim, resync: bool) {
    let s = &c.shared;
    let result = s
        .cfg
        .pipeline(&c.name)
        .and_then(|p| run_pipeline(&s.cfg, p, resync, &s.log));
    if let Err(e) = result {
        s.log.error(
            "run could not start",
            &[("pipeline", c.name.clone().into()), ("error", e.to_string().into())],
        );
    }
}

pub fn serve(cfg: Config, log: Logger, o: Options) -> Result<()> {
    if !o.listen.ip().is_loopback() && !o.allow_remote_plaintext {
        return Err(Error::config(format!(
            "refusing to serve on {}: the API has no TLS of its own, and its bearer token would cross the network \
             in clear text",
            o.listen
        ))
        .with_hint(
            "listen on 127.0.0.1 behind a TLS reverse proxy, or pass --allow-remote-plaintext on a trusted network",
        ));
    }
    if o.token.expose().len() < 16 {
        return Err(Error::config("the API token must be at least 16 characters")
            .with_hint("generate one, e.g. `openssl rand -hex 32`"));
    }
    // Fail now, not at the first request, if the state store is unusable.
    let state = Mutex::new(SqliteState::open(&cfg.state)?);
    let server = Server::http(o.listen).map_err(|e| Error::config(format!("cannot listen on {}: {e}", o.listen)))?;
    log.info("management API listening", &[("address", o.listen.to_string().into())]);
    let shared = Arc::new(Shared {
        cfg,
        log: log.clone(),
        token: o.token,
        running: Mutex::new(HashSet::new()),
        state,
    });
    if let Some(every) = o.every {
        let s = Arc::clone(&shared);
        std::thread::spawn(move || {
            loop {
                for p in &s.cfg.pipelines {
                    // A pipeline already running (started through the API) is skipped this round.
                    if let Some(c) = claim(&s, &p.name) {
                        run_claimed(c, false);
                    }
                }
                std::thread::sleep(every);
            }
        });
    }
    for req in server.incoming_requests() {
        let (code, content_type, body) = route(&shared, &req);
        let mut resp = Response::from_string(body)
            .with_status_code(code)
            .with_header(header("Content-Type", content_type));
        if code == 401 {
            resp = resp.with_header(header("WWW-Authenticate", "Bearer"));
        }
        if let Err(e) = req.respond(resp) {
            log.warn("response not sent", &[("error", e.to_string().into())]);
        }
    }
    Ok(())
}

fn header(name: &str, value: &str) -> Header {
    Header::from_bytes(name.as_bytes(), value.as_bytes()).expect("static header")
}

const JSON: &str = "application/json";

fn error(code: u16, message: &str) -> (u16, &'static str, String) {
    (code, JSON, json!({ "error": message }).to_string())
}

/// Compares in time independent of where the inputs differ (the length is not secret).
fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn authorized(shared: &Shared, req: &Request) -> bool {
    req.headers().iter().any(|h| {
        h.field.equiv("Authorization")
            && h.value
                .as_str()
                .strip_prefix("Bearer ")
                .is_some_and(|t| same(t.as_bytes(), shared.token.expose().as_bytes()))
    })
}

fn query_param<'q>(query: &'q str, name: &str) -> Option<&'q str> {
    query
        .split('&')
        .filter_map(|kv| kv.split_once('='))
        .find(|(k, _)| *k == name)
        .map(|(_, v)| v)
}

fn route(shared: &Arc<Shared>, req: &Request) -> (u16, &'static str, String) {
    let (path, query) = req.url().split_once('?').unwrap_or((req.url(), ""));
    let segments: Vec<&str> = path.trim_matches('/').split('/').collect();
    let method = req.method();
    if *method == Method::Get && segments == ["healthz"] {
        return (200, JSON, json!({ "status": "ok" }).to_string());
    }
    if !authorized(shared, req) {
        return error(401, "missing or wrong bearer token");
    }
    let limit = match query_param(query, "limit").map(str::parse::<usize>) {
        None => Ok(20),
        Some(Ok(n)) if (1..=1000).contains(&n) => Ok(n),
        Some(_) => Err(error(400, "limit must be between 1 and 1000")),
    };
    let known = |name: &str| shared.cfg.pipelines.iter().any(|p| p.name == name);
    let result = match (method, segments.as_slice()) {
        (Method::Get, ["metrics"]) => metrics(shared).map(|m| (200, "text/plain; version=0.0.4", m)),
        (Method::Get, ["v1", "pipelines"]) => pipelines(shared).map(|v| (200, JSON, v.to_string())),
        (_, ["v1", "pipelines", name, ..]) if !known(name) => return error(404, "no such pipeline"),
        (Method::Get, ["v1", "pipelines", name, "runs"]) => match limit {
            Err(e) => return e,
            Ok(n) => state(shared)
                .runs(Some(name), n)
                .map(|r| (200, JSON, json!(r.iter().map(run_json).collect::<Vec<_>>()).to_string())),
        },
        (Method::Post, ["v1", "pipelines", name, "runs"]) => {
            let resync = query_param(query, "resync") == Some("true");
            match claim(shared, name) {
                None => return error(409, "a run of this pipeline is already in progress"),
                Some(c) => {
                    std::thread::spawn(move || run_claimed(c, resync));
                    Ok((
                        202,
                        JSON,
                        json!({ "pipeline": name, "started": true, "resync": resync }).to_string(),
                    ))
                }
            }
        }
        (Method::Get, ["v1", "pipelines", name, "dead-letters"]) => match limit {
            Err(e) => return e,
            Ok(n) => state(shared).dead_letters(name, n).map(|r| {
                (
                    200,
                    JSON,
                    json!(r.iter().map(dead_letter_json).collect::<Vec<_>>()).to_string(),
                )
            }),
        },
        _ => return error(404, "no such endpoint"),
    };
    result.unwrap_or_else(|e| {
        shared.log.error("request failed", &[("error", e.to_string().into())]);
        error(500, &e.to_string())
    })
}

fn state(shared: &Shared) -> std::sync::MutexGuard<'_, SqliteState> {
    shared.state.lock().unwrap_or_else(PoisonError::into_inner)
}

fn is_running(shared: &Shared, name: &str) -> bool {
    shared
        .running
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .contains(name)
}

fn pipelines(shared: &Shared) -> Result<serde_json::Value> {
    let s = state(shared);
    let mut out = Vec::new();
    for p in &shared.cfg.pipelines {
        out.push(json!({
            "name": p.name,
            "mode": p.mode.as_str(),
            "streams": p.streams.len(),
            "running": is_running(shared, &p.name),
            "last_run": s.runs(Some(&p.name), 1)?.first().map(run_json),
        }));
    }
    Ok(json!(out))
}

/// A per-pipeline value from (pipeline, latest run, latest successful run).
type Pick<'a> = dyn Fn(&str, &Option<RunRow>, &Option<RunRow>) -> Option<f64> + 'a;

/// Prometheus text format. Every value but `running` comes from the state store, so it survives restarts and
/// covers runs started by `syncforge run` too.
fn metrics(shared: &Shared) -> Result<String> {
    let s = state(shared);
    let mut last: Vec<(&str, Option<RunRow>, Option<RunRow>)> = Vec::new();
    for p in &shared.cfg.pipelines {
        // The latest finished run: a run in progress has no outcome yet. Abandoned runs are closed when the next
        // one starts, so at most the latest is still running.
        let finished = s.runs(Some(&p.name), 2)?.into_iter().find(|r| r.status != "running");
        last.push((&p.name, finished, s.last_succeeded(&p.name)?));
    }
    drop(s);
    let mut out = String::new();
    let mut family = |name: &str, help: &str, values: Vec<(String, f64)>| {
        let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} gauge");
        for (labels, v) in values {
            let _ = writeln!(out, "{name}{{{labels}}} {v}");
        }
    };
    let at = |t: &Option<String>| t.as_deref().and_then(rfc3339_to_unix);
    family(
        "syncforge_info",
        "SyncForge version.",
        vec![(format!("version=\"{VERSION}\""), 1.0)],
    );
    let per = |f: &Pick<'_>| -> Vec<(String, f64)> {
        last.iter()
            .filter_map(|(p, l, ok)| f(p, l, ok).map(|v| (format!("pipeline=\"{p}\""), v)))
            .collect()
    };
    family(
        "syncforge_pipeline_running",
        "1 while a run of the pipeline started by this server is in progress.",
        per(&|p, _, _| Some(f64::from(u8::from(is_running(shared, p))))),
    );
    family(
        "syncforge_last_run_succeeded",
        "1 if the latest finished run succeeded, 0 otherwise.",
        per(&|_, l, _| l.as_ref().map(|r| f64::from(u8::from(r.status == "succeeded")))),
    );
    family(
        "syncforge_last_run_timestamp_seconds",
        "When the latest finished run finished.",
        per(&|_, l, _| l.as_ref().and_then(|r| at(&r.finished_at))),
    );
    family(
        "syncforge_last_run_duration_seconds",
        "Duration of the latest finished run.",
        per(&|_, l, _| {
            l.as_ref()
                .and_then(|r| Some(at(&r.finished_at)? - at(&Some(r.started_at.clone()))?))
        }),
    );
    family(
        "syncforge_last_success_timestamp_seconds",
        "When the latest successful run finished.",
        per(&|_, _, ok| ok.as_ref().and_then(|r| at(&r.finished_at))),
    );
    let mut rows = Vec::new();
    for (p, l, _) in &last {
        if let Some(r) = l {
            for kind in ["records_read", "upserted", "deleted", "dead_lettered", "superseded"] {
                if let Some(v) = r.stats.get(kind).and_then(serde_json::Value::as_f64) {
                    rows.push((format!("pipeline=\"{p}\",kind=\"{kind}\""), v));
                }
            }
        }
    }
    family(
        "syncforge_last_run_rows",
        "Row counts of the latest finished run, by kind.",
        rows,
    );
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_comparison_and_query_parameters() {
        assert!(same(b"abcdefghijklmnop", b"abcdefghijklmnop"));
        assert!(!same(b"abcdefghijklmnop", b"abcdefghijklmnoq"));
        assert!(!same(b"abc", b"abcd"));
        assert_eq!(query_param("limit=5&resync=true", "resync"), Some("true"));
        assert_eq!(query_param("limit=5", "resync"), None);
    }

    /// A run in progress has no outcome: the last-run metrics keep showing the latest finished run.
    #[test]
    fn metrics_report_the_latest_finished_run() {
        use syncforge_core::log::{Format, Level};
        use syncforge_core::state::{RunStats, RunStatus, StateStore};
        let dir = tempfile::tempdir().unwrap();
        let cfg = syncforge_core::config::parse(
            "version: 1
state: s.db
pipelines:
  - name: p
    source: { kind: postgres, url: \"postgres://u@h/a\", tls: disable }
    destination: { kind: sqlite, path: d.db }
    mode: full
    streams: [{ source: t }]
",
            &dir.path().join("c.yaml"),
            dir.path(),
        )
        .unwrap();
        let mut store = SqliteState::open(&cfg.state).unwrap();
        let shared = Shared {
            log: Logger::new(Format::Text, Level::Error),
            token: Secret::new("x"),
            running: Mutex::default(),
            state: Mutex::new(SqliteState::open(&cfg.state).unwrap()),
            cfg,
        };
        let run = store.start_run("p", "full").unwrap();
        store
            .finish_run(run, RunStatus::Succeeded, &RunStats::default(), None)
            .unwrap();
        store.start_run("p", "full").unwrap();
        let m = metrics(&shared).unwrap();
        assert!(m.contains("syncforge_last_run_succeeded{pipeline=\"p\"} 1"), "{m}");
        assert!(
            m.contains("syncforge_last_run_timestamp_seconds{pipeline=\"p\"}"),
            "{m}"
        );
    }
}
