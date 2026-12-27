//! `syncforge` — the command-line interface (docs/cli.md).
//!
//! Exit codes: 0 success · 1 failure · 2 invalid configuration or usage · 3 reconciliation found differences ·
//! 4 the pipeline is locked by another run.

use clap::{Parser, Subcommand, ValueEnum};
use serde_json::json;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;
use syncforge_core::config::{self, Config, Endpoint, PipelineConfig};
use syncforge_core::connector::{Destination, Finding, Health, Source, StreamBinding};
use syncforge_core::engine::{Engine, RunOptions, RunReport, retry};
use syncforge_core::log::{Format, Level, Logger};
use syncforge_core::reconcile::{OrderedScan, StreamReport, compare};
use syncforge_core::state::{RunStatus, StateStore};
use syncforge_core::{Error, ErrorKind, Result};
use syncforge_state::SqliteState;

mod serve;

const VERSION: &str = env!("CARGO_PKG_VERSION");

#[derive(Parser)]
#[command(name = "syncforge", version = VERSION, about = "Reliable, verifiable data synchronization")]
struct Cli {
    /// Configuration file.
    #[arg(short, long, global = true, default_value = "syncforge.yaml")]
    config: PathBuf,
    /// Log format on stderr.
    #[arg(long, global = true, value_enum, default_value = "text")]
    log_format: LogFormat,
    /// Minimum log level.
    #[arg(long, global = true, value_enum, default_value = "info")]
    log_level: LogLevel,
    /// Print command results as JSON on stdout.
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Clone, Copy, ValueEnum)]
enum LogFormat {
    Text,
    Json,
}

#[derive(Clone, Copy, ValueEnum)]
enum LogLevel {
    Debug,
    Info,
    Warn,
    Error,
}

#[derive(Subcommand)]
enum Command {
    /// Check the configuration file without connecting to anything.
    Validate,
    /// Synchronize one pipeline (or all of them).
    Run {
        /// Pipeline name; omit to run every pipeline in order.
        #[arg(short, long)]
        pipeline: Option<String>,
        /// Forget the checkpoints and synchronize from the beginning.
        #[arg(long)]
        resync: bool,
        /// Repeat the run with this pause between runs (e.g. 30s, 5m, 1h) until the process is stopped.
        #[arg(long, value_parser = parse_duration)]
        every: Option<Duration>,
    },
    /// Show each stream's checkpoint and the latest run per pipeline.
    Status {
        #[arg(short, long)]
        pipeline: Option<String>,
    },
    /// Show execution history.
    History {
        #[arg(short, long)]
        pipeline: Option<String>,
        #[arg(long, default_value_t = 20)]
        limit: usize,
    },
    /// Compare source and destination contents and report differences with their keys.
    Reconcile {
        /// Pipeline name; may be omitted when the file defines only one.
        #[arg(short, long)]
        pipeline: Option<String>,
        /// Only this stream (destination name).
        #[arg(long)]
        stream: Option<String>,
        /// Rows per page read from each side.
        #[arg(long, default_value_t = 5000)]
        page_size: usize,
        /// How many differing keys to print per stream.
        #[arg(long, default_value_t = 20)]
        show: usize,
    },
    /// List records skipped under `on_invalid: dead_letter` or `on_conflict: dead_letter`.
    DeadLetters {
        /// Pipeline name; may be omitted when the file defines only one.
        #[arg(short, long)]
        pipeline: Option<String>,
        #[arg(long, default_value_t = 50)]
        limit: usize,
    },
    /// Remove a cdc pipeline's replication slot, so the source stops retaining WAL for it. The pipeline's next
    /// run then needs --resync (a new snapshot).
    DropSlot {
        /// Pipeline name; may be omitted when the file defines only one.
        #[arg(short, long)]
        pipeline: Option<String>,
    },
    /// Serve the management API (docs/api.md): run history, run triggers, dead letters and Prometheus metrics,
    /// behind a bearer token. With --every, also runs every pipeline on that schedule.
    Serve {
        /// Address to listen on.
        #[arg(long, default_value = "127.0.0.1:7878")]
        listen: std::net::SocketAddr,
        /// Environment variable holding the API token (at least 16 characters).
        #[arg(long, conflicts_with = "token_file", required_unless_present = "token_file")]
        token_env: Option<String>,
        /// File holding the API token.
        #[arg(long)]
        token_file: Option<PathBuf>,
        /// Run every pipeline in order, with this pause between rounds (e.g. 30s, 5m, 1h).
        #[arg(long, value_parser = parse_duration)]
        every: Option<Duration>,
        /// Allow a non-loopback address although the API has no TLS of its own.
        #[arg(long)]
        allow_remote_plaintext: bool,
    },
    /// Check a pipeline end to end without synchronizing: connections, tables, privileges, checkpoints and source
    /// health (replication slot lag, cursor indexes). May create SyncForge's bookkeeping tables, never yours.
    Doctor {
        /// Pipeline name; omit to check every pipeline.
        #[arg(short, long)]
        pipeline: Option<String>,
    },
}

fn parse_duration(s: &str) -> std::result::Result<Duration, String> {
    let (num, unit) = s.split_at(s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len()));
    let n: u64 = num
        .parse()
        .map_err(|_| format!("invalid duration '{s}' (examples: 30s, 5m, 1h)"))?;
    let secs = match unit {
        "s" | "" => n,
        "m" => n * 60,
        "h" => n * 3600,
        _ => return Err(format!("invalid duration unit in '{s}' (use s, m or h)")),
    };
    if secs == 0 {
        return Err("duration must be positive".into());
    }
    Ok(Duration::from_secs(secs))
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let log = Logger::new(
        match cli.log_format {
            LogFormat::Text => Format::Text,
            LogFormat::Json => Format::Json,
        },
        match cli.log_level {
            LogLevel::Debug => Level::Debug,
            LogLevel::Info => Level::Info,
            LogLevel::Warn => Level::Warn,
            LogLevel::Error => Level::Error,
        },
    );
    match execute(&cli, &log) {
        Ok(code) => code,
        Err(e) => {
            eprintln!("error: {}", e.message);
            if let Some(h) = &e.hint {
                eprintln!("hint: {h}");
            }
            ExitCode::from(match e.kind {
                ErrorKind::Config => 2,
                ErrorKind::Locked => 4,
                _ => 1,
            })
        }
    }
}

fn print(cli: &Cli, value: &serde_json::Value, human: impl FnOnce() -> String) {
    if cli.json {
        println!("{}", serde_json::to_string_pretty(value).unwrap_or_default());
    } else {
        print!("{}", human());
    }
}

pub fn make_source(ep: &Endpoint) -> Result<Box<dyn Source>> {
    match ep.kind.as_str() {
        "postgres" => Ok(Box::new(syncforge_postgres::PgSource::new(ep.clone()))),
        k => Err(Error::config(format!("'{k}' cannot be used as a source"))),
    }
}

pub fn make_destination(ep: &Endpoint) -> Result<Box<dyn Destination>> {
    match ep.kind.as_str() {
        "postgres" => Ok(Box::new(syncforge_postgres::PgDestination::new(ep.clone()))),
        "sqlite" => Ok(Box::new(syncforge_sqlite::SqliteDestination::new(ep)?)),
        k => Err(Error::config(format!("'{k}' cannot be used as a destination"))),
    }
}

fn execute(cli: &Cli, log: &Logger) -> Result<ExitCode> {
    let cfg = config::load(&cli.config)?;
    match &cli.command {
        Command::Validate => {
            let summary: Vec<_> = cfg
                .pipelines
                .iter()
                .map(|p| {
                    json!({"pipeline": p.name, "mode": p.mode.as_str(), "streams": p.streams.len(),
                           "source": p.source.describe(), "destination": p.destination.describe()})
                })
                .collect();
            print(cli, &json!({"valid": true, "pipelines": summary}), || {
                let mut s = format!("{} is valid\n", cfg.path.display());
                for p in &cfg.pipelines {
                    s.push_str(&format!(
                        "  {} ({}, {} stream(s)): {} -> {}\n",
                        p.name,
                        p.mode.as_str(),
                        p.streams.len(),
                        p.source.describe(),
                        p.destination.describe()
                    ));
                }
                s
            });
            Ok(ExitCode::SUCCESS)
        }
        Command::Run {
            pipeline,
            resync,
            every,
        } => {
            let selected: Vec<&PipelineConfig> = match pipeline {
                Some(n) => vec![cfg.pipeline(n)?],
                None => cfg.pipelines.iter().collect(),
            };
            let mut resync = *resync;
            loop {
                let mut code = ExitCode::SUCCESS;
                let mut reports = Vec::new();
                for p in &selected {
                    match run_pipeline(&cfg, p, resync, log) {
                        Ok(r) => {
                            if r.error_kind == Some(ErrorKind::Locked) {
                                code = ExitCode::from(4);
                            } else if r.status != RunStatus::Succeeded {
                                code = ExitCode::from(1);
                            }
                            reports.push(r);
                        }
                        // In a repeating loop a setup failure (e.g. the state file) is reported and retried next round.
                        Err(e) if every.is_some() => {
                            log.error("run could not start", &[("error", e.to_string().into())])
                        }
                        Err(e) => return Err(e),
                    }
                }
                print(cli, &serde_json::to_value(&reports).unwrap_or_default(), || {
                    reports.iter().map(human_report).collect()
                });
                // A resync applies to the first round only; later rounds continue from the new checkpoints.
                resync = false;
                match every {
                    Some(d) => std::thread::sleep(*d),
                    None => return Ok(code),
                }
            }
        }
        Command::Status { pipeline } => {
            let state = SqliteState::open(&cfg.state)?;
            let cps = state.checkpoints(pipeline.as_deref())?;
            let mut latest = Vec::new();
            for p in &cfg.pipelines {
                if pipeline.as_ref().is_none_or(|n| n == &p.name) {
                    latest.extend(state.runs(Some(&p.name), 1)?);
                }
            }
            let v = json!({
                "checkpoints": cps.iter().map(|c| json!({"pipeline": c.pipeline, "stream": c.scope,
                    "position": c.position, "run": c.run, "updated_at": c.updated_at})).collect::<Vec<_>>(),
                "latest_runs": latest.iter().map(run_json).collect::<Vec<_>>(),
            });
            print(cli, &v, || {
                let mut s = String::from("checkpoints:\n");
                for c in &cps {
                    s.push_str(&format!(
                        "  {}/{}  {}  (run {}, {})\n",
                        c.pipeline, c.scope, c.position, c.run, c.updated_at
                    ));
                }
                s.push_str("latest runs:\n");
                for r in &latest {
                    s.push_str(&format!(
                        "  #{} {} {} {} {}\n",
                        r.id,
                        r.pipeline,
                        r.status,
                        r.started_at,
                        r.error.as_deref().unwrap_or("")
                    ));
                }
                s
            });
            Ok(ExitCode::SUCCESS)
        }
        Command::History { pipeline, limit } => {
            let state = SqliteState::open(&cfg.state)?;
            let runs = state.runs(pipeline.as_deref(), *limit)?;
            print(cli, &json!(runs.iter().map(run_json).collect::<Vec<_>>()), || {
                runs.iter()
                    .map(|r| {
                        let n = |k: &str| r.stats[k].as_u64().unwrap_or(0);
                        format!(
                            "#{:<5} {:<20} {:<11} {:<9} {} → {}  read {}, upserted {}, deleted {}, dead-lettered {}{}\n",
                            r.id,
                            r.pipeline,
                            r.mode,
                            r.status,
                            r.started_at,
                            r.finished_at.as_deref().unwrap_or("-"),
                            n("records_read"),
                            n("upserted"),
                            n("deleted"),
                            n("dead_lettered"),
                            r.error.as_deref().map(|e| format!("\n       error: {e}")).unwrap_or_default()
                        )
                    })
                    .collect()
            });
            Ok(ExitCode::SUCCESS)
        }
        Command::Reconcile {
            pipeline,
            stream,
            page_size,
            show,
        } => reconcile(
            cli,
            &cfg,
            cfg.pipeline_or_only(pipeline.as_deref())?,
            stream.as_deref(),
            *page_size,
            *show,
            log,
        ),
        Command::DeadLetters { pipeline, limit } => {
            let p = cfg.pipeline_or_only(pipeline.as_deref())?;
            let state = SqliteState::open(&cfg.state)?;
            let rows = state.dead_letters(&p.name, *limit)?;
            let v = json!(rows.iter().map(dead_letter_json).collect::<Vec<_>>());
            print(cli, &v, || {
                rows.iter()
                    .map(|r| {
                        format!(
                            "#{} run {} {} key={} {} — {}\n",
                            r.id, r.run, r.stream, r.key, r.created_at, r.reason
                        )
                    })
                    .collect()
            });
            Ok(ExitCode::SUCCESS)
        }
        Command::DropSlot { pipeline } => {
            let p = cfg.pipeline_or_only(pipeline.as_deref())?;
            let cdc = p
                .cdc
                .as_ref()
                .ok_or_else(|| Error::config(format!("pipeline {} does not use mode cdc", p.name)))?;
            let dropped = make_source(&p.source)?.cdc_drop(cdc)?;
            let v = json!({"pipeline": p.name, "slot": cdc.slot, "dropped": dropped});
            print(cli, &v, || match dropped {
                true => format!("dropped replication slot {}; the next run needs --resync\n", cdc.slot),
                false => format!("replication slot {} did not exist\n", cdc.slot),
            });
            Ok(ExitCode::SUCCESS)
        }
        Command::Serve {
            listen,
            token_env,
            token_file,
            every,
            allow_remote_plaintext,
        } => {
            let token = match (token_env, token_file) {
                (Some(v), _) => syncforge_core::secret::SecretRef::Env(v.clone()),
                (None, Some(f)) => syncforge_core::secret::SecretRef::File(f.clone()),
                (None, None) => return Err(Error::config("serve needs --token-env or --token-file")),
            }
            .resolve()
            .map_err(|e| Error::config(e.message))?;
            serve::serve(
                cfg,
                log.clone(),
                serve::Options {
                    listen: *listen,
                    every: *every,
                    token,
                    allow_remote_plaintext: *allow_remote_plaintext,
                },
            )?;
            Ok(ExitCode::SUCCESS)
        }
        Command::Doctor { pipeline } => {
            let pipelines: Vec<&PipelineConfig> = match pipeline {
                Some(name) => vec![cfg.pipeline(name)?],
                None => cfg.pipelines.iter().collect(),
            };
            let reports: Vec<_> = pipelines.iter().map(|p| (p.name.clone(), doctor(&cfg, p))).collect();
            let worst = reports
                .iter()
                .flat_map(|(_, f)| f.iter().map(|f| f.health))
                .max()
                .unwrap_or(Health::Ok);
            let v = json!(
                reports
                    .iter()
                    .map(|(p, f)| json!({"pipeline": p, "findings": f}))
                    .collect::<Vec<_>>()
            );
            print(cli, &v, || {
                let mut s = String::new();
                for (p, findings) in &reports {
                    s.push_str(&format!("{p}\n"));
                    for f in findings {
                        let mark = match f.health {
                            Health::Ok => "ok  ",
                            Health::Warn => "WARN",
                            Health::Fail => "FAIL",
                        };
                        s.push_str(&format!("  {mark} {}: {}\n", f.check, f.detail));
                    }
                }
                s
            });
            Ok(if worst == Health::Fail {
                ExitCode::from(1)
            } else {
                ExitCode::SUCCESS
            })
        }
    }
}

/// Every check of one pipeline. Failures are findings, not errors, so one report shows them all.
fn doctor(cfg: &Config, p: &PipelineConfig) -> Vec<Finding> {
    let mut out = Vec::new();
    let mut state = match SqliteState::open(&cfg.state) {
        Ok(s) => {
            out.push(Finding::new("state store", Health::Ok, cfg.state.display().to_string()));
            Some(s)
        }
        Err(e) => {
            out.push(Finding::from_error("state store", &e));
            None
        }
    };
    let mut source = match make_source(&p.source) {
        Ok(s) => s,
        Err(e) => return [out, vec![Finding::from_error("source", &e)]].concat(),
    };
    let mut bindings = Vec::new();
    for (index, sc) in p.streams.iter().enumerate() {
        let check = format!("source table {}", sc.source);
        match source.discover(sc, p.mode) {
            Ok(schema) => {
                out.push(Finding::new(
                    check,
                    Health::Ok,
                    format!(
                        "{} column(s), key ({})",
                        schema.columns.len(),
                        schema.key_names().join(", ")
                    ),
                ));
                bindings.push(StreamBinding {
                    index,
                    config: sc.clone(),
                    schema,
                });
            }
            Err(e) => out.push(Finding::from_error(check, &e)),
        }
    }
    if bindings.len() < p.streams.len() {
        return out;
    }
    match source.diagnose(p.mode, p.cdc.as_ref(), &bindings) {
        Ok(f) => out.extend(f),
        Err(e) => out.push(Finding::from_error("source diagnostics", &e)),
    }
    let mut destination = match make_destination(&p.destination) {
        Ok(d) => d,
        Err(e) => return [out, vec![Finding::from_error("destination", &e)]].concat(),
    };
    match destination.lock(&p.name) {
        Ok(()) => out.push(Finding::new("run lock", Health::Ok, "free")),
        Err(e) if e.kind == ErrorKind::Locked => {
            out.push(Finding::new("run lock", Health::Warn, "held: a run is in progress"))
        }
        Err(e) => return [out, vec![Finding::from_error("destination", &e)]].concat(),
    }
    let prepared =
        syncforge_core::transform::outputs(p, &bindings).and_then(|(_, dest)| destination.prepare(&p.name, &dest));
    match prepared {
        Ok(()) => out.push(Finding::new(
            "destination tables",
            Health::Ok,
            "compatible with every stream",
        )),
        Err(e) => return [out, vec![Finding::from_error("destination tables", &e)]].concat(),
    }
    let scopes: Vec<String> = match p.mode {
        config::Mode::Cdc => vec![syncforge_core::engine::CDC_SCOPE.to_string()],
        _ => bindings.iter().map(|b| b.scope().to_string()).collect(),
    };
    for scope in scopes {
        let check = format!("checkpoint {scope}");
        let dest = destination.read_checkpoint(&p.name, &scope);
        let saved = state.as_mut().map(|s| s.checkpoint(&p.name, &scope));
        out.push(match (dest, saved) {
            (Err(e), _) | (_, Some(Err(e))) => Finding::from_error(check, &e),
            (Ok(None), Some(Ok(Some(_)))) => Finding::new(
                check,
                Health::Fail,
                "the destination lost its checkpoint (reset or replaced): the next run refuses until --resync",
            ),
            (Ok(None), _) => Finding::new(check, Health::Ok, "none yet: the next run starts from the beginning"),
            (Ok(Some(d)), Some(Ok(Some(s)))) if d != s => Finding::new(
                check,
                Health::Ok,
                "the state store is behind the destination; the next run repairs it",
            ),
            (Ok(Some(_)), _) => Finding::new(check, Health::Ok, "present"),
        });
    }
    out
}

fn run_pipeline(cfg: &Config, p: &PipelineConfig, resync: bool, log: &Logger) -> Result<RunReport> {
    let mut source = make_source(&p.source)?;
    let mut destination = make_destination(&p.destination)?;
    let mut state = SqliteState::open(&cfg.state)?;
    let workers = || Ok((make_source(&p.source)?, make_destination(&p.destination)?));
    Engine::new(p, source.as_mut(), destination.as_mut(), &mut state, log.clone())
        .with_workers(&workers)
        .run(RunOptions { resync })
}

fn human_report(r: &RunReport) -> String {
    let mut s = format!(
        "run #{} {} {} in {} ms: read {}, upserted {}, deleted {}, dead-lettered {}, retries {}\n",
        r.run,
        r.pipeline,
        r.status.as_str(),
        r.duration_ms,
        r.stats.records_read,
        r.stats.upserted,
        r.stats.deleted,
        r.stats.dead_lettered,
        r.stats.retries
    );
    if r.stats.superseded > 0 {
        s.insert_str(
            s.len() - 1,
            &format!(", superseded by newer destination writes {}", r.stats.superseded),
        );
    }
    for st in &r.streams {
        if let Some(e) = &st.error {
            s.push_str(&format!("  stream {} failed: {e}\n", st.stream));
        }
    }
    if let Some(e) = &r.error {
        s.push_str(&format!("  error: {e}\n"));
    }
    s
}

fn dead_letter_json(r: &syncforge_state::DeadLetterRow) -> serde_json::Value {
    json!({"id": r.id, "run": r.run, "stream": r.stream,
           "key": serde_json::from_str::<serde_json::Value>(&r.key).unwrap_or_default(),
           "reason": r.reason, "created_at": r.created_at})
}

fn run_json(r: &syncforge_state::RunRow) -> serde_json::Value {
    json!({"id": r.id, "pipeline": r.pipeline, "mode": r.mode, "status": r.status, "started_at": r.started_at,
           "finished_at": r.finished_at, "stats": r.stats, "error": r.error})
}

fn reconcile(
    cli: &Cli,
    cfg: &Config,
    p: &PipelineConfig,
    only: Option<&str>,
    page: usize,
    show: usize,
    log: &Logger,
) -> Result<ExitCode> {
    let mut source = make_source(&p.source)?;
    let mut destination = make_destination(&p.destination)?;
    let log = log.with("pipeline", p.name.as_str());
    let mut retries = 0;
    // Holding the run lock keeps a concurrent sync from showing up as differences.
    retry(&p.retry, &log, "lock", &mut retries, |_| destination.lock(&p.name))?;
    let mut bindings = Vec::new();
    for (index, sc) in p.streams.iter().enumerate() {
        if only.is_some_and(|o| o != sc.destination) {
            continue;
        }
        let schema = retry(&p.retry, &log, "discover", &mut retries, |_| {
            source.discover(sc, p.mode)
        })?;
        bindings.push(StreamBinding {
            index,
            config: sc.clone(),
            schema,
        });
    }
    if bindings.is_empty() {
        return Err(Error::config(format!(
            "pipeline {} has no stream {}",
            p.name,
            only.unwrap_or("")
        )));
    }
    let (transforms, dest) = syncforge_core::transform::outputs(p, &bindings)?;
    retry(&p.retry, &log, "prepare", &mut retries, |_| {
        destination.prepare(&p.name, &dest)
    })?;
    let mut reports: Vec<StreamReport> = Vec::new();
    for ((b, db), t) in bindings.iter().zip(&dest).zip(&transforms) {
        let started = std::time::Instant::now();
        let src = source.as_mut();
        let dst = destination.as_mut();
        let (mut r1, mut r2) = (0u64, 0u64);
        let mut s = OrderedScan::new("source", b, page, None, |a, n| {
            retry(&p.retry, &log, "scan source", &mut r1, |_| src.scan(b, a, n))
        });
        let mut d = OrderedScan::new("destination", b, page, None, |a, n| {
            retry(&p.retry, &log, "scan destination", &mut r2, |_| dst.scan(db, a, n))
        });
        let mut samples = Vec::new();
        let mut rep = compare(&mut s, &mut d, b, t, |diff, key| {
            if samples.len() < show {
                samples.push((diff.as_str().to_string(), key.to_json().to_string()));
            }
            Ok(())
        })?;
        rep.samples = samples;
        log.info(
            "stream reconciled",
            &[
                ("stream", b.scope().into()),
                ("consistent", rep.is_consistent().into()),
                ("source_rows", rep.source_rows.into()),
                ("destination_rows", rep.destination_rows.into()),
                ("missing", rep.missing_in_destination.into()),
                ("extra", rep.extra_in_destination.into()),
                ("different", rep.different.into()),
                ("duration_ms", (started.elapsed().as_millis() as u64).into()),
            ],
        );
        reports.push(rep);
    }
    let consistent = reports.iter().all(|r| r.is_consistent());
    // The stored report has counts only: keys are row data and stay out of the state file.
    let stored: Vec<_> = reports
        .iter()
        .map(|r| {
            let mut r = r.clone();
            r.samples.clear();
            r
        })
        .collect();
    let mut state = SqliteState::open(&cfg.state)?;
    state.save_reconciliation(&p.name, consistent, &serde_json::to_value(&stored).unwrap_or_default())?;
    print(
        cli,
        &json!({"pipeline": p.name, "consistent": consistent, "streams": reports}),
        || {
            let mut s = String::new();
            for r in &reports {
                s.push_str(&format!(
                    "{}: {} — source {} rows, destination {} rows, matching {}, missing {}, extra {}, different {}\n",
                    r.stream,
                    if r.is_consistent() { "CONSISTENT" } else { "DIFFERENT" },
                    r.source_rows,
                    r.destination_rows,
                    r.matching,
                    r.missing_in_destination,
                    r.extra_in_destination,
                    r.different
                ));
                for (kind, key) in &r.samples {
                    s.push_str(&format!("  {kind:<24} key {key}\n"));
                }
            }
            s
        },
    );
    Ok(if consistent {
        ExitCode::SUCCESS
    } else {
        ExitCode::from(3)
    })
}
