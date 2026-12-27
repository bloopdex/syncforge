//! The executor: checkpoint protocol, recovery, retries and invalid-record isolation (docs/architecture.md §4).
//!
//! Per batch: read (no source side effect) → apply data + checkpoint in the destination (atomic when the
//! destination is transactional) → mirror the checkpoint in the state store. A crash between any two steps
//! leaves the destination's checkpoint describing exactly the data it holds; the next run resumes from it.

use crate::config::{CdcConfig, Mode, OnConflict, OnInvalid, PipelineConfig, RetryPolicy};
use crate::connector::{ApplyStats, Destination, Position, Source, StreamBinding};
use crate::log::Logger;
use crate::model::{Change, Key, value_from_json};
use crate::reconcile::OrderedScan;
use crate::state::{DeadLetter, RunStats, RunStatus, StateStore};
use crate::transform::{Transform, outputs};
use crate::{Error, ErrorKind, Result, failpoint};
use serde_json::json;
use std::borrow::Cow;
use std::cmp::Ordering;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// The checkpoint scope of a CDC pipeline's change log position (stream scopes are destination table names).
pub const CDC_SCOPE: &str = "@cdc";

#[derive(Debug, Clone, Copy, Default)]
#[non_exhaustive]
pub struct RunOptions {
    /// Forget every checkpoint of the pipeline and synchronize from the beginning.
    pub resync: bool,
}

impl RunOptions {
    pub fn with_resync(mut self, resync: bool) -> RunOptions {
        self.resync = resync;
        self
    }
}

#[derive(Debug, Clone, serde::Serialize)]
#[non_exhaustive]
pub struct StreamOutcome {
    pub stream: String,
    pub stats: RunStats,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize)]
#[non_exhaustive]
pub struct RunReport {
    pub run: i64,
    pub pipeline: String,
    pub status: RunStatus,
    pub stats: RunStats,
    pub streams: Vec<StreamOutcome>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// Kind of the error that stopped the whole run (not a single stream), if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error_kind: Option<ErrorKind>,
    pub duration_ms: u64,
}

pub struct Engine<'a> {
    pub pipeline: &'a PipelineConfig,
    pub source: &'a mut dyn Source,
    pub destination: &'a mut dyn Destination,
    pub state: &'a mut dyn StateStore,
    pub log: Logger,
    /// What the destination sees: each stream's transform and its destination-side binding (set per run).
    out: Arc<Output>,
    /// Opens the extra source and destination sessions of `parallelism` workers.
    workers: Option<&'a ConnectorFactory<'a>>,
}

/// Opens one more source and destination session for a pipeline (each worker of a parallel run owns one pair).
pub type ConnectorFactory<'f> = dyn Fn() -> Result<(Box<dyn Source>, Box<dyn Destination>)> + Sync + 'f;

#[derive(Default)]
struct Output {
    transforms: Vec<Transform>,
    bindings: Vec<StreamBinding>,
}

impl<'a> Engine<'a> {
    pub fn new(
        pipeline: &'a PipelineConfig,
        source: &'a mut dyn Source,
        destination: &'a mut dyn Destination,
        state: &'a mut dyn StateStore,
        log: Logger,
    ) -> Self {
        Engine {
            pipeline,
            source,
            destination,
            state,
            log,
            out: Arc::default(),
            workers: None,
        }
    }

    /// Lets the run use `parallelism` workers, each with the sessions `factory` opens. Without it, a pipeline with
    /// `parallelism` above 1 is refused.
    pub fn with_workers(mut self, factory: &'a ConnectorFactory<'a>) -> Self {
        self.workers = Some(factory);
        self
    }
}

/// Runs `op` with capped exponential backoff while it fails transiently.
pub fn retry<T>(
    policy: &RetryPolicy,
    log: &Logger,
    what: &str,
    retries: &mut u64,
    mut op: impl FnMut(u32) -> Result<T>,
) -> Result<T> {
    let mut attempt = 1;
    let mut backoff = policy.initial_backoff;
    loop {
        match op(attempt) {
            Err(e) if e.is_transient() && attempt < policy.max_attempts => {
                *retries += 1;
                let wait = jitter(backoff);
                log.warn(
                    "transient failure, retrying",
                    &[
                        ("operation", what.into()),
                        ("attempt", attempt.into()),
                        ("wait_ms", (wait.as_millis() as u64).into()),
                        ("error", e.to_string().into()),
                    ],
                );
                std::thread::sleep(wait);
                backoff = (backoff * 2).min(policy.max_backoff);
                attempt += 1;
            }
            other => return other,
        }
    }
}

/// A mutex guard that survives poisoning: a worker panic is caught and fails the run, and each guarded call is
/// a single state-store write, so the data behind a poisoned lock is still consistent.
fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// The run's state store, shared by the workers of a parallel run.
struct SharedState<'s, 'a, 'b>(&'s Mutex<&'a mut (dyn StateStore + 'b)>);

impl StateStore for SharedState<'_, '_, '_> {
    fn start_run(&mut self, pipeline: &str, mode: &str) -> Result<i64> {
        lock(self.0).start_run(pipeline, mode)
    }
    fn finish_run(&mut self, run: i64, status: RunStatus, stats: &RunStats, error: Option<&str>) -> Result<()> {
        lock(self.0).finish_run(run, status, stats, error)
    }
    fn checkpoint(&mut self, pipeline: &str, scope: &str) -> Result<Option<Position>> {
        lock(self.0).checkpoint(pipeline, scope)
    }
    fn save_checkpoint(&mut self, pipeline: &str, scope: &str, position: &Position, run: i64) -> Result<()> {
        lock(self.0).save_checkpoint(pipeline, scope, position, run)
    }
    fn clear_checkpoint(&mut self, pipeline: &str, scope: &str) -> Result<()> {
        lock(self.0).clear_checkpoint(pipeline, scope)
    }
    fn dead_letter(&mut self, letter: &DeadLetter) -> Result<()> {
        lock(self.0).dead_letter(letter)
    }
    fn stream_columns(&mut self, pipeline: &str, scope: &str) -> Result<Option<Vec<String>>> {
        lock(self.0).stream_columns(pipeline, scope)
    }
    fn save_stream_columns(&mut self, pipeline: &str, scope: &str, columns: &[String]) -> Result<()> {
        lock(self.0).save_stream_columns(pipeline, scope, columns)
    }
}

/// Full jitter in [backoff/2, backoff], seeded from the clock (no RNG dependency; quality is irrelevant here).
fn jitter(d: Duration) -> Duration {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|t| t.subsec_nanos())
        .unwrap_or(0) as u64;
    let half = d.as_millis() as u64 / 2;
    Duration::from_millis(half + if half == 0 { 0 } else { nanos % (half + 1) })
}

impl Engine<'_> {
    pub fn run(&mut self, opts: RunOptions) -> Result<RunReport> {
        let started = Instant::now();
        let name = self.pipeline.name.clone();
        let run = self.state.start_run(&name, self.pipeline.mode.as_str())?;
        self.log = self.log.with("pipeline", name.as_str()).with("run", run);
        self.log.info(
            "run started",
            &[
                ("mode", self.pipeline.mode.as_str().into()),
                ("source", self.pipeline.source.describe().into()),
                ("destination", self.pipeline.destination.describe().into()),
            ],
        );
        let mut streams = Vec::new();
        let result = self.run_inner(run, opts, &mut streams);
        let mut stats = RunStats::default();
        for s in &streams {
            stats.add(&s.stats);
        }
        let failed_streams: Vec<_> = streams
            .iter()
            .filter(|s| s.error.is_some())
            .map(|s| s.stream.clone())
            .collect();
        if let Err(e) = &result {
            self.log.error(
                "run failed",
                &[("error", e.to_string().into()), ("kind", e.kind.as_str().into())],
            );
        }
        let error_kind = result.as_ref().err().map(|e| e.kind);
        let error = match (&result, failed_streams.is_empty()) {
            (Err(e), _) => Some(e.to_string()),
            (Ok(()), false) => Some(format!("stream(s) failed: {}", failed_streams.join(", "))),
            (Ok(()), true) => None,
        };
        let status = if error.is_some() {
            RunStatus::Failed
        } else {
            RunStatus::Succeeded
        };
        self.state.finish_run(run, status, &stats, error.as_deref())?;
        let duration_ms = started.elapsed().as_millis() as u64;
        self.log.info(
            "run finished",
            &[
                ("status", status.as_str().into()),
                ("records_read", stats.records_read.into()),
                ("upserted", stats.upserted.into()),
                ("deleted", stats.deleted.into()),
                ("dead_lettered", stats.dead_lettered.into()),
                ("superseded", stats.superseded.into()),
                ("retries", stats.retries.into()),
                ("duration_ms", duration_ms.into()),
            ],
        );
        Ok(RunReport {
            run,
            pipeline: name,
            status,
            stats,
            streams,
            error,
            error_kind,
            duration_ms,
        })
    }

    fn run_inner(&mut self, run: i64, opts: RunOptions, outcomes: &mut Vec<StreamOutcome>) -> Result<()> {
        let p = self.pipeline;
        // Config files are validated on load; a library caller building PipelineConfig by hand is checked here, because
        // any other policy would make the pair overwrite or echo.
        if p.cdc.as_ref().is_some_and(|c| c.bidirectional)
            && let Some(s) = p
                .streams
                .iter()
                .find(|s| s.on_conflict != OnConflict::Latest || s.delete_missing || !s.transform.is_empty())
        {
            return Err(Error::config(format!(
                "stream {}: a bidirectional pipeline needs on_conflict: latest, no delete_missing and no transform",
                s.source
            )));
        }
        let mut retries = 0;
        retry(&p.retry, &self.log, "lock", &mut retries, |_| {
            self.destination.lock(&p.name)
        })?;
        let mut bindings = Vec::new();
        for (index, sc) in p.streams.iter().enumerate() {
            let schema = retry(&p.retry, &self.log, "discover", &mut retries, |_| {
                self.source.discover(sc, p.mode)
            })
            .map_err(|e| e.context(format!("stream {}", sc.source)))?;
            bindings.push(StreamBinding {
                index,
                config: sc.clone(),
                schema,
            });
        }
        if !self.destination.capabilities().conflict_detection
            && let Some(b) = bindings.iter().find(|b| crate::conflict::detects(b))
        {
            return Err(Error::config(format!(
                "stream {}: this destination cannot detect conflicts; use on_conflict: overwrite",
                b.scope()
            )));
        }
        if !self.destination.capabilities().latest_wins
            && let Some(b) = bindings.iter().find(|b| crate::conflict::latest(b))
        {
            return Err(Error::config(format!(
                "stream {}: this destination cannot resolve conflicts by commit time; on_conflict: latest needs a \
                 postgres destination",
                b.scope()
            )));
        }
        if p.parallelism > 1 && !self.destination.capabilities().parallel_apply {
            return Err(Error::config(format!(
                "parallelism {}: this destination applies one stream at a time; set parallelism: 1",
                p.parallelism
            )));
        }
        let (transforms, dest) = outputs(p, &bindings)?;
        self.out = Arc::new(Output {
            transforms,
            bindings: dest,
        });
        let out = Arc::clone(&self.out);
        retry(&p.retry, &self.log, "prepare", &mut retries, |_| {
            self.destination.prepare(&p.name, &out.bindings)
        })?;
        if p.mode == Mode::Cdc {
            let log = self.log.with("stream", CDC_SCOPE);
            let mut stats = RunStats {
                retries,
                ..Default::default()
            };
            let res = self.sync_cdc(run, &bindings, opts, &log, &mut stats, outcomes);
            outcomes.push(StreamOutcome {
                stream: CDC_SCOPE.to_string(),
                stats,
                error: res.as_ref().err().map(|e| e.to_string()),
            });
            return res;
        }
        if p.parallelism > 1 && bindings.len() > 1 {
            return self.run_parallel(run, &bindings, opts, retries, outcomes);
        }
        for b in &bindings {
            outcomes.push(self.stream_job(run, b, opts, std::mem::take(&mut retries), false));
        }
        Ok(())
    }

    /// Up to `parallelism` workers take streams in configuration order, each with its own source and destination
    /// sessions; the run's state store is shared. A stream's batches stay in order within its worker, so every
    /// per-stream guarantee holds unchanged. A worker that cannot start drops out and the others take its streams;
    /// a worker that panics stops the others from taking new ones. Streams nobody took are reported as not started,
    /// and only then does the start failure fail the run.
    fn run_parallel(
        &mut self,
        run: i64,
        bindings: &[StreamBinding],
        opts: RunOptions,
        retries: u64,
        outcomes: &mut Vec<StreamOutcome>,
    ) -> Result<()> {
        let p = self.pipeline;
        let factory = self
            .workers
            .ok_or_else(|| Error::config("parallelism above 1 needs a connector factory (Engine::with_workers)"))?;
        let next = AtomicUsize::new(0);
        let stop = AtomicBool::new(false);
        let extra_retries = AtomicU64::new(retries);
        let done = Mutex::new(Vec::new());
        let failure = Mutex::new(None::<Error>);
        let state = Mutex::new(&mut *self.state);
        let (log, out) = (self.log.clone(), Arc::clone(&self.out));
        std::thread::scope(|sc| {
            for w in 0..p.parallelism.min(bindings.len()) {
                let (log, out) = (log.with("worker", w as u64), Arc::clone(&out));
                let (state, next, stop, done, failure, extra_retries) =
                    (&state, &next, &stop, &done, &failure, &extra_retries);
                let fail = move |e: Error| {
                    lock(failure).get_or_insert(e);
                };
                sc.spawn(move || {
                    let body = std::panic::AssertUnwindSafe(|| {
                        let mut r = 0;
                        let setup = factory().and_then(|(src, mut dst)| {
                            retry(&p.retry, &log, "prepare", &mut r, |_| {
                                dst.prepare(&p.name, &out.bindings)
                            })?;
                            Ok((src, dst))
                        });
                        extra_retries.fetch_add(r, AtomicOrdering::SeqCst);
                        let (mut src, mut dst) = match setup {
                            Ok(pair) => pair,
                            Err(e) => return fail(e.context(format!("worker {w}"))),
                        };
                        let mut shared = SharedState(state);
                        let mut worker = Engine {
                            pipeline: p,
                            source: &mut *src,
                            destination: &mut *dst,
                            state: &mut shared,
                            log: log.clone(),
                            out: Arc::clone(&out),
                            workers: None,
                        };
                        while !stop.load(AtomicOrdering::SeqCst) {
                            let i = next.fetch_add(1, AtomicOrdering::SeqCst);
                            let Some(b) = bindings.get(i) else { break };
                            let o = worker.stream_job(run, b, opts, 0, true);
                            lock(done).push((i, o));
                        }
                    });
                    if let Err(panic) = std::panic::catch_unwind(body) {
                        stop.store(true, AtomicOrdering::SeqCst);
                        let what = panic
                            .downcast_ref::<&str>()
                            .map(|s| s.to_string())
                            .or_else(|| panic.downcast_ref::<String>().cloned())
                            .unwrap_or_default();
                        fail(Error::internal(format!("worker {w} panicked: {what}")));
                    }
                });
            }
        });
        let mut finished: Vec<Option<StreamOutcome>> = (0..bindings.len()).map(|_| None).collect();
        for (i, o) in done.into_inner().unwrap_or_else(|e| e.into_inner()) {
            finished[i] = Some(o);
        }
        let failure = failure.into_inner().unwrap_or_else(|e| e.into_inner());
        let not_started = finished.iter().any(Option::is_none);
        let first = outcomes.len();
        for (b, o) in bindings.iter().zip(finished) {
            outcomes.push(o.unwrap_or_else(|| StreamOutcome {
                stream: b.scope().to_string(),
                stats: RunStats::default(),
                error: Some("not started: a worker could not start".into()),
            }));
        }
        outcomes[first].stats.retries += extra_retries.into_inner();
        // The main session was idle while the workers ran: confirm it still holds the pipeline lock (a lost session
        // re-takes it on reconnect, or the run fails if another runner has it).
        let mut r = 0;
        retry(&p.retry, &self.log, "lock", &mut r, |_| self.destination.lock(&p.name))?;
        outcomes[first].stats.retries += r;
        match failure {
            Some(e) if not_started => Err(e),
            Some(e) => {
                self.log.warn(
                    "a worker could not start; the other workers synchronized every stream",
                    &[("error", e.to_string().into())],
                );
                Ok(())
            }
            None => Ok(()),
        }
    }

    /// One stream: (for a worker, whose source has not seen it yet) discovery, the stream lock where the
    /// destination has them, the schema-change check, the sync, then the column record. The stream lock is
    /// released when the stream is done, so a run never holds more than one per session.
    fn stream_job(
        &mut self,
        run: i64,
        b: &StreamBinding,
        opts: RunOptions,
        retries: u64,
        rediscover: bool,
    ) -> StreamOutcome {
        let p = self.pipeline;
        let log = self.log.with("stream", b.scope());
        let mut stats = RunStats {
            retries,
            ..Default::default()
        };
        let mut locked = None;
        let res = (|| -> Result<()> {
            if rediscover {
                let schema = retry(&p.retry, &log, "discover", &mut stats.retries, |_| {
                    self.source.discover(&b.config, p.mode)
                })
                .map_err(|e| e.context(format!("stream {}", b.config.source)))?;
                if schema != b.schema {
                    return Err(Error::schema(format!(
                        "stream {}: the source table changed while the run was starting",
                        b.scope()
                    ))
                    .with_hint("run again"));
                }
            }
            locked = self.stream_lock(b, &log, &mut stats.retries)?;
            let columns = self.check_columns(b, opts, &log)?;
            self.sync_stream(run, b, opts, &log, &mut stats)?;
            self.save_columns(b, columns)
        })();
        if let Some(name) = locked
            && let Err(e) = self.destination.unlock(&name)
        {
            // Not fatal: the lock ends with the session at the latest.
            log.warn("could not release the stream lock", &[("error", e.to_string().into())]);
        }
        if let Err(e) = &res {
            log.error(
                "stream failed",
                &[("error", e.to_string().into()), ("kind", e.kind.as_str().into())],
            );
        } else {
            log.info(
                "stream synchronized",
                &[
                    ("records_read", stats.records_read.into()),
                    ("upserted", stats.upserted.into()),
                    ("deleted", stats.deleted.into()),
                ],
            );
        }
        StreamOutcome {
            stream: b.scope().to_string(),
            stats,
            error: res.err().map(|e| e.to_string()),
        }
    }

    /// Takes the stream's own lock (ADR-010) where the destination has stream locks; returns its name.
    fn stream_lock(&mut self, b: &StreamBinding, log: &Logger, retries: &mut u64) -> Result<Option<String>> {
        if !self.destination.capabilities().parallel_apply {
            return Ok(None);
        }
        let p = self.pipeline;
        let name = format!("{}:{}", p.name, b.scope());
        retry(&p.retry, log, "lock", retries, |_| self.destination.lock(&name))?;
        Ok(Some(name))
    }

    /// Schema changes: incremental and cdc modes only copy rows that change, so a column that is new (or changed
    /// type) since the last run would be missing from every row copied before. Such a stream is refused until
    /// `--resync`. Full mode copies every row each run and needs no check.
    ///
    /// Returns the column list to record once the run has succeeded (recording it earlier would let a failed
    /// `--resync` leave it claiming rows that were never rewritten), or `None` when it is unchanged.
    fn check_columns(&mut self, b: &StreamBinding, opts: RunOptions, log: &Logger) -> Result<Option<Vec<String>>> {
        let p = self.pipeline;
        let mut cur: Vec<String> = b
            .schema
            .columns
            .iter()
            .map(|c| format!("{}:{}", c.name, c.ty.name()))
            .collect();
        // Rows already written carry the transform of their time (and its mask key), so a changed transform is a
        // schema change too.
        if !b.config.transform.is_empty() {
            let fp = blake3::hash(b.config.transform.fingerprint().as_bytes()).to_hex();
            let key = self.out.transforms[b.index]
                .key_id()
                .map(|k| format!(":{k}"))
                .unwrap_or_default();
            cur.push(format!("@transform:{}{key}", &fp[..16]));
        }
        let prev = self.state.stream_columns(&p.name, b.scope())?;
        // No record (an upgrade from 1.x, or a lost state store) but rows already written: they may predate the
        // transform, and incremental modes would never rewrite them.
        if prev.is_none() && !b.config.transform.is_empty() && p.mode != Mode::Full && !opts.resync {
            let scope = if p.mode == Mode::Cdc { CDC_SCOPE } else { b.scope() };
            if self.destination.read_checkpoint(&p.name, scope)?.is_some() {
                return Err(Error::schema(format!(
                    "stream {}: a transform is configured, but rows were synchronized before SyncForge recorded \
                     one (an upgrade from 1.x, or a lost state store); they may not be transformed",
                    b.scope()
                ))
                .with_hint("run with --resync once to rewrite every row with the transform"));
            }
        }
        if let Some(prev) = &prev
            && p.mode != Mode::Full
            && !opts.resync
        {
            let transform = |v: &[String]| v.iter().find(|c| c.starts_with('@')).cloned();
            if transform(prev) != transform(&cur) {
                return Err(Error::schema(format!(
                    "stream {}: its transform changed since the last run, and rows synchronized before were \
                     written with the previous one",
                    b.scope()
                ))
                .with_hint("run with --resync to rewrite every row, or restore the previous transform"));
            }
            let name = |c: &String| c.rsplit_once(':').map_or(c.clone(), |(n, _)| n.to_string());
            let new: Vec<String> = cur.iter().filter(|c| !prev.contains(c)).map(name).collect();
            if !new.is_empty() {
                return Err(Error::schema(format!(
                    "stream {}: column(s) {} are new or changed type since the last run, and rows synchronized \
                     before do not carry them",
                    b.scope(),
                    new.join(", ")
                ))
                .with_hint(
                    "run with --resync to copy every row again, or list the previous columns under `columns:`",
                ));
            }
            let gone: Vec<String> = prev.iter().filter(|c| !cur.contains(c)).map(name).collect();
            if !gone.is_empty() {
                log.warn(
                    "columns are no longer synchronized; the destination keeps their last values",
                    &[("columns", gone.join(", ").into())],
                );
            }
        }
        Ok((prev.as_ref() != Some(&cur)).then_some(cur))
    }

    fn save_columns(&mut self, b: &StreamBinding, columns: Option<Vec<String>>) -> Result<()> {
        match columns {
            Some(c) => self.state.save_stream_columns(&self.pipeline.name, b.scope(), &c),
            None => Ok(()),
        }
    }

    /// Decides where a stream resumes. For a transactional destination its checkpoint is the truth; the state
    /// store is repaired from it. A destination that lost its checkpoint is never silently resynchronized.
    fn resolve_checkpoint(
        &mut self,
        scope: &str,
        opts: RunOptions,
        log: &Logger,
        stats: &mut RunStats,
    ) -> Result<Option<Position>> {
        let p = self.pipeline;
        if opts.resync {
            retry(&p.retry, log, "clear checkpoint", &mut stats.retries, |_| {
                self.destination.clear_checkpoint(&p.name, scope)
            })?;
            self.state.clear_checkpoint(&p.name, scope)?;
            log.info("checkpoint cleared for resynchronization", &[]);
            return Ok(None);
        }
        let from_state = self.state.checkpoint(&p.name, scope)?;
        if !self.destination.capabilities().transactional {
            return Ok(from_state);
        }
        let from_dest = retry(&p.retry, log, "read checkpoint", &mut stats.retries, |_| {
            self.destination.read_checkpoint(&p.name, scope)
        })?;
        match (from_dest, from_state) {
            (Some(d), s) => {
                if s.as_ref() != Some(&d) {
                    stats.recovered_checkpoints += 1;
                    // Positions hold key and cursor values (possibly personal data): never logged.
                    log.warn(
                        "state store checkpoint differs from the destination's; using the destination's",
                        &[],
                    );
                    self.state.save_checkpoint(&p.name, scope, &d, 0)?;
                }
                Ok(Some(d))
            }
            (None, Some(_)) => Err(Error::state(format!(
                "the destination has no checkpoint for stream {scope}, but the state store has one"
            ))
            .with_hint("the destination was reset or replaced; run with --resync to synchronize from the beginning")),
            (None, None) => Ok(None),
        }
    }

    fn sync_stream(
        &mut self,
        run: i64,
        b: &StreamBinding,
        opts: RunOptions,
        log: &Logger,
        stats: &mut RunStats,
    ) -> Result<()> {
        let stored = self.resolve_checkpoint(b.scope(), opts, log, stats)?;
        match self.pipeline.mode {
            Mode::Incremental => self.sync_incremental(run, b, stored, log, stats),
            Mode::Full => self.sync_full(run, b, stored, log, stats),
            Mode::Cdc => Err(Error::internal("cdc pipelines are synchronized as a whole")),
        }
    }

    /// CDC: start a change log (replication slot), snapshot every stream with full mode, then apply the log from
    /// the slot's start. The snapshot may already contain some logged changes; re-applying them in commit order
    /// converges because every logged change carries the whole row (upsert) or the key (delete). One checkpoint
    /// scope (`@cdc`) commits with each batch of whole source transactions.
    fn sync_cdc(
        &mut self,
        run: i64,
        bindings: &[StreamBinding],
        opts: RunOptions,
        log: &Logger,
        stats: &mut RunStats,
        outcomes: &mut Vec<StreamOutcome>,
    ) -> Result<()> {
        let p = self.pipeline;
        let cdc = p
            .cdc
            .as_ref()
            .ok_or_else(|| Error::internal("mode cdc without a cdc block"))?;
        // Every stream is written by this one session: hold all their locks (ADR-010) before clearing or copying.
        for b in bindings {
            self.stream_lock(b, log, &mut stats.retries)?;
        }
        let mut columns = Vec::new();
        for b in bindings {
            columns.push(self.check_columns(b, opts, log)?);
        }
        self.sync_cdc_log(run, cdc, bindings, opts, log, stats, outcomes)?;
        for (b, c) in bindings.iter().zip(columns) {
            self.save_columns(b, c)?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn sync_cdc_log(
        &mut self,
        run: i64,
        cdc: &CdcConfig,
        bindings: &[StreamBinding],
        opts: RunOptions,
        log: &Logger,
        stats: &mut RunStats,
        outcomes: &mut Vec<StreamOutcome>,
    ) -> Result<()> {
        let p = self.pipeline;
        let mut pos = match self.resolve_checkpoint(CDC_SCOPE, opts, log, stats)? {
            Some(s) => s,
            None => {
                // Nothing was applied from a change log: every stream is copied again from a fresh snapshot, so
                // stale per-stream checkpoints (an older full-mode run) must not let the copy skip rows.
                for b in bindings {
                    retry(&p.retry, log, "clear checkpoint", &mut stats.retries, |_| {
                        self.destination.clear_checkpoint(&p.name, b.scope())
                    })?;
                    self.state.clear_checkpoint(&p.name, b.scope())?;
                }
                let start = retry(&p.retry, log, "start change log", &mut stats.retries, |_| {
                    self.source.cdc_start(cdc, bindings, true)
                })?;
                log.info("change log started; taking the snapshot", &[]);
                let first = Position(json!({"phase": "snapshot", "log": start.0, "done": []}));
                self.commit(run, CDC_SCOPE, &[], &Position::start(), &first, log, stats)?;
                first
            }
        };
        if pos.get("phase").and_then(|v| v.as_str()) == Some("snapshot") {
            let mut done: Vec<String> = match pos.get("done") {
                Some(serde_json::Value::Array(d)) => d.iter().filter_map(|v| v.as_str().map(String::from)).collect(),
                _ => return Err(Error::state("malformed cdc checkpoint").with_hint("run with --resync to start over")),
            };
            for b in bindings {
                if done.iter().any(|d| d == b.scope()) {
                    continue;
                }
                let blog = self.log.with("stream", b.scope());
                let mut bstats = RunStats::default();
                let res = self
                    .resolve_checkpoint(b.scope(), RunOptions::default(), &blog, &mut bstats)
                    .and_then(|stored| self.sync_full(run, b, stored, &blog, &mut bstats));
                outcomes.push(StreamOutcome {
                    stream: b.scope().to_string(),
                    stats: bstats,
                    error: res.as_ref().err().map(|e| e.to_string()),
                });
                res.map_err(|e| e.context(format!("snapshot of {}", b.scope())))?;
                done.push(b.scope().to_string());
                let next = Position(json!({"phase": "snapshot", "log": pos.get("log"), "done": done}));
                self.commit(run, CDC_SCOPE, &[], &pos, &next, log, stats)?;
                pos = next;
            }
            let next = Position(json!({"phase": "stream", "log": pos.get("log")}));
            self.commit(run, CDC_SCOPE, &[], &pos, &next, log, stats)?;
            pos = next;
            log.info("snapshot complete; applying the change log", &[]);
        }
        let Some(mut from) = pos
            .get("log")
            .filter(|_| pos.get("phase").and_then(|v| v.as_str()) == Some("stream"))
            .cloned()
            .map(Position)
        else {
            return Err(Error::state("malformed cdc checkpoint").with_hint("run with --resync to start over"));
        };
        // The log only carries changes: a stream added after the snapshot would never get its existing rows.
        // Every snapshotted stream has its full-mode checkpoint in the destination.
        for b in bindings {
            let snapshot = retry(&p.retry, log, "read checkpoint", &mut stats.retries, |_| {
                self.destination.read_checkpoint(&p.name, b.scope())
            })?;
            if snapshot.is_none() {
                return Err(Error::schema(format!(
                    "stream {} was added to cdc pipeline {} after its snapshot, so its existing rows were never \
                     copied",
                    b.scope(),
                    p.name
                ))
                .with_hint("run with --resync to take a new snapshot of every stream"));
            }
        }
        loop {
            let batch = retry(&p.retry, log, "read change log", &mut stats.retries, |_| {
                self.source.cdc_read(cdc, bindings, &from, p.batch_size)
            })?;
            failpoint::hit("after_read")?;
            if batch.next != from {
                let next = Position(json!({"phase": "stream", "log": batch.next.0}));
                stats.records_read += batch.changes.len() as u64;
                self.commit(run, CDC_SCOPE, &batch.changes, &pos, &next, log, stats)?;
                pos = next;
            }
            from = batch.next;
            if batch.exhausted {
                return Ok(());
            }
        }
    }

    fn sync_incremental(
        &mut self,
        run: i64,
        b: &StreamBinding,
        stored: Option<Position>,
        log: &Logger,
        stats: &mut RunStats,
    ) -> Result<()> {
        let p = self.pipeline;
        let mut committed = stored.clone().unwrap_or_else(Position::start);
        let mut pos = self.source.resume_position(b, p.mode, stored.as_ref())?;
        loop {
            let batch = retry(&p.retry, log, "read", &mut stats.retries, |_| {
                self.source.read(b, p.mode, &pos, p.batch_size)
            })?;
            failpoint::hit("after_read")?;
            if !batch.changes.is_empty() {
                stats.records_read += batch.changes.len() as u64;
                self.commit(run, b.scope(), &batch.changes, &committed, &batch.next, log, stats)?;
                committed = batch.next.clone();
            }
            pos = batch.next;
            if batch.exhausted {
                return Ok(());
            }
        }
    }

    /// Full mode: copy every row (keyset pages), then — when `delete_missing` — delete destination rows absent
    /// from the source. The engine wraps the source position in a phase so an interrupted copy or sweep resumes
    /// where it stopped and a completed one starts a new epoch.
    fn sync_full(
        &mut self,
        run: i64,
        b: &StreamBinding,
        stored: Option<Position>,
        log: &Logger,
        stats: &mut RunStats,
    ) -> Result<()> {
        let p = self.pipeline;
        let phase = stored
            .as_ref()
            .and_then(|s| s.get("phase"))
            .and_then(|v| v.as_str())
            .unwrap_or("");
        let epoch = stored
            .as_ref()
            .and_then(|s| s.get("epoch"))
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let (epoch, mut committed) = match (phase, &stored) {
            ("copy" | "sweep", Some(s)) => (epoch, s.clone()),
            ("complete", _) | ("", None) => (epoch + 1, Position(json!({"phase": "copy", "epoch": epoch + 1}))),
            _ => {
                return Err(
                    Error::state(format!("unrecognized full-mode checkpoint for stream {}", b.scope()))
                        .with_hint("run with --resync to start over"),
                );
            }
        };
        if phase != "sweep" {
            let inner = committed.get("source").cloned().map(Position);
            let mut pos = self.source.resume_position(b, Mode::Full, inner.as_ref())?;
            loop {
                let batch = retry(&p.retry, log, "read", &mut stats.retries, |_| {
                    self.source.read(b, Mode::Full, &pos, p.batch_size)
                })?;
                failpoint::hit("after_read")?;
                let next_phase = if batch.exhausted {
                    if b.config.delete_missing {
                        json!({"phase": "sweep", "epoch": epoch, "after": null})
                    } else {
                        json!({"phase": "complete", "epoch": epoch})
                    }
                } else {
                    json!({"phase": "copy", "epoch": epoch, "source": batch.next.0})
                };
                let next = Position(next_phase);
                stats.records_read += batch.changes.len() as u64;
                self.commit(run, b.scope(), &batch.changes, &committed, &next, log, stats)?;
                committed = next;
                pos = batch.next;
                if batch.exhausted {
                    break;
                }
            }
        }
        if committed.get("phase").and_then(|v| v.as_str()) == Some("sweep") {
            self.sweep(run, b, &mut committed, epoch, log, stats)?;
        }
        Ok(())
    }

    /// Deletes destination rows whose keys no longer exist at the source, page by page in key order. Each page's
    /// deletes commit with the sweep position, so an interrupted sweep resumes after the last committed page.
    #[allow(clippy::too_many_arguments)]
    fn sweep(
        &mut self,
        run: i64,
        b: &StreamBinding,
        committed: &mut Position,
        epoch: u64,
        log: &Logger,
        stats: &mut RunStats,
    ) -> Result<()> {
        let p = self.pipeline;
        let mut after = match committed.get("after") {
            Some(serde_json::Value::Array(vals)) => Some(key_from_json(b, vals)?),
            _ => None,
        };
        let page = p.batch_size;
        let out = Arc::clone(&self.out);
        loop {
            let dest_page = retry(&p.retry, log, "scan destination", &mut stats.retries, |_| {
                self.destination.scan(&out.bindings[b.index], after.as_ref(), page)
            })?;
            let last_page = dest_page.len() < page;
            // The merge below deletes every destination key it does not find at the source, so a destination that
            // orders keys differently would turn live rows into deletes. Refuse instead (fail closed).
            let mut prev = after.clone();
            for row in &dest_page {
                let k = row.key(&b.schema);
                if prev.as_ref().is_some_and(|p| p.cmp_canonical(&k) != Ordering::Less) {
                    return Err(Error::schema(format!(
                        "destination {} returned keys out of canonical order; refusing to delete anything",
                        b.scope()
                    ))
                    .with_hint(
                        "the destination key columns must have the same types as the source's (docs/connectors.md)",
                    ));
                }
                prev = Some(k);
            }
            let Some(hi) = dest_page.last().map(|r| r.key(&b.schema)) else {
                let done = Position(json!({"phase": "complete", "epoch": epoch}));
                self.commit(run, b.scope(), &[], committed, &done, log, stats)?;
                *committed = done;
                return Ok(());
            };
            // Source keys in (after, hi], merged against the destination page.
            let mut missing = Vec::new();
            {
                let source = &mut *self.source;
                let mut retries = 0;
                let mut src = OrderedScan::new("source", b, page, after.clone(), |a, n| {
                    retry(&p.retry, log, "scan source", &mut retries, |_| source.scan(b, a, n))
                });
                for row in &dest_page {
                    let k = row.key(&b.schema);
                    loop {
                        match src.peek()? {
                            Some(s) if s.key(&b.schema).cmp_canonical(&k) == Ordering::Less => {
                                src.next_record()?;
                            }
                            Some(s) if s.key(&b.schema).cmp_canonical(&k) == Ordering::Equal => break,
                            _ => {
                                missing.push(Change::delete(b.index, row.clone()));
                                break;
                            }
                        }
                    }
                }
                drop(src);
                stats.retries += retries;
            }
            let next = if last_page {
                Position(json!({"phase": "complete", "epoch": epoch}))
            } else {
                Position(json!({"phase": "sweep", "epoch": epoch, "after": hi.to_json()}))
            };
            if !missing.is_empty() {
                log.info("deleting rows missing at the source", &[("rows", missing.len().into())]);
            }
            self.commit(run, b.scope(), &missing, committed, &next, log, stats)?;
            *committed = next;
            if last_page {
                return Ok(());
            }
            after = Some(hi);
        }
    }

    /// Transforms and applies one batch of source changes and advances the checkpoint of `scope`, isolating
    /// invalid records when the policy allows. `Change::stream` indexes the pipeline's streams.
    #[allow(clippy::too_many_arguments)]
    fn commit(
        &mut self,
        run: i64,
        scope: &str,
        changes: &[Change],
        prev: &Position,
        next: &Position,
        log: &Logger,
        stats: &mut RunStats,
    ) -> Result<()> {
        let out = Arc::clone(&self.out);
        let changes = if out.transforms.iter().all(Transform::is_identity) {
            Cow::Borrowed(changes)
        } else {
            Cow::Owned(changes.iter().map(|c| out.transforms[c.stream].change(c)).collect())
        };
        let applied = self.apply_isolating(run, &out.bindings, scope, &changes, prev, next, log, stats)?;
        stats.upserted += applied.upserted;
        stats.deleted += applied.deleted;
        stats.superseded += applied.superseded;
        stats.batches += 1;
        failpoint::hit("after_apply")?;
        // The destination holds the truth for transactional destinations; a failure here is repaired next run.
        self.state.save_checkpoint(&self.pipeline.name, scope, next, run)?;
        failpoint::hit("after_state")?;
        log.debug("batch committed", &[("changes", changes.len().into())]);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_isolating(
        &mut self,
        run: i64,
        bindings: &[StreamBinding],
        scope: &str,
        changes: &[Change],
        prev: &Position,
        next: &Position,
        log: &Logger,
        stats: &mut RunStats,
    ) -> Result<ApplyStats> {
        let p = self.pipeline;
        let transactional = self.destination.capabilities().transactional;
        let result = retry(&p.retry, log, "apply", &mut stats.retries, |attempt| {
            // A transient failure during COMMIT leaves the outcome unknown. The destination's checkpoint says
            // whether the batch landed; re-applying would still be harmless (upserts), but not re-counted.
            if attempt > 1 && transactional && next != prev {
                let current = self.destination.read_checkpoint(&p.name, scope)?;
                if current.as_ref() == Some(next) {
                    log.warn("batch had committed before the failure; not re-applied", &[]);
                    return Ok(ApplyStats::default());
                }
            }
            failpoint::hit("before_apply")?;
            self.destination.apply(&p.name, scope, bindings, changes, next)
        });
        match result {
            Err(e) if isolates(p, &e, bindings, None) => {
                if changes.len() <= 1 {
                    if let Some(c) = changes.first() {
                        if !isolates(p, &e, bindings, Some(c.stream)) {
                            return Err(e);
                        }
                        let b = &bindings[c.stream];
                        let key = c.record.key(&b.schema);
                        log.warn(
                            "record dead-lettered",
                            &[
                                ("stream", b.scope().into()),
                                ("key", key.display_safe().into()),
                                ("reason", e.message.clone().into()),
                            ],
                        );
                        self.state.dead_letter(&DeadLetter {
                            run,
                            pipeline: p.name.clone(),
                            stream: b.scope().to_string(),
                            key: key.to_json().to_string(),
                            reason: e.message.clone(),
                        })?;
                        stats.dead_lettered += 1;
                    }
                    // Advance past the rejected record.
                    return retry(&p.retry, log, "apply", &mut stats.retries, |_| {
                        self.destination.apply(&p.name, scope, bindings, &[], next)
                    });
                }
                // Bisect: the left half lands without advancing the checkpoint (a replay is idempotent), the right
                // half carries the batch's checkpoint.
                let mid = changes.len() / 2;
                let l = self.apply_isolating(run, bindings, scope, &changes[..mid], prev, prev, log, stats)?;
                let r = self.apply_isolating(run, bindings, scope, &changes[mid..], prev, next, log, stats)?;
                Ok(ApplyStats {
                    upserted: l.upserted + r.upserted,
                    deleted: l.deleted + r.deleted,
                    superseded: l.superseded + r.superseded,
                })
            }
            Err(e) if e.kind == ErrorKind::InvalidRecord => Err(e.with_hint(
                "fix the source record, or set on_invalid: dead_letter to skip invalid records and record them",
            )),
            other => other,
        }
    }
}

/// Whether `e` is skipped and recorded as a dead letter rather than stopping the run: invalid records under
/// `on_invalid: dead_letter`, conflicts on a stream with `on_conflict: dead_letter`. With `stream: None` (a batch
/// that may mix streams), whether bisecting could isolate such a record.
fn isolates(p: &PipelineConfig, e: &Error, bindings: &[StreamBinding], stream: Option<usize>) -> bool {
    match e.kind {
        ErrorKind::InvalidRecord => p.on_invalid == OnInvalid::DeadLetter,
        ErrorKind::Conflict => match stream {
            Some(s) => bindings[s].config.on_conflict == OnConflict::DeadLetter,
            None => bindings.iter().any(|b| b.config.on_conflict == OnConflict::DeadLetter),
        },
        _ => false,
    }
}

fn key_from_json(b: &StreamBinding, vals: &[serde_json::Value]) -> Result<Key> {
    if vals.len() != b.schema.key.len() {
        return Err(Error::state(format!(
            "checkpoint key of {} has the wrong arity",
            b.scope()
        )));
    }
    vals.iter()
        .zip(&b.schema.key)
        .map(|(v, &i)| value_from_json(v, &b.schema.columns[i].ty))
        .collect::<Result<Vec<_>>>()
        .map(Key)
}

/// The error for a stored checkpoint that cannot be interpreted: never guessed around, always refused with the remedy.
pub fn malformed_checkpoint(b: &StreamBinding, what: &str) -> Error {
    Error::state(format!("malformed checkpoint {what} for {}", b.scope())).with_hint("run with --resync to start over")
}

/// Decodes a key stored by a connector in its position (`[v1, v2, …]`).
pub fn key_from_position(b: &StreamBinding, v: Option<&serde_json::Value>) -> Result<Option<Key>> {
    match v {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::Array(vals)) => key_from_json(b, vals)
            .map(Some)
            .map_err(|_| malformed_checkpoint(b, "key")),
        Some(_) => Err(malformed_checkpoint(b, "key")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{Mode, StreamConfig};
    use crate::connector::{Capabilities, ReadBatch};
    use crate::log::{Format, Level};
    use crate::model::{Column, LogicalType, Op, Record, Schema, Value};
    use crate::state::MemoryState;
    use std::collections::BTreeMap;

    fn rec(id: i64) -> Record {
        Record {
            values: vec![Value::Int(id)],
        }
    }

    fn id(r: &Record) -> i64 {
        match r.values[0] {
            Value::Int(i) => i,
            _ => unreachable!(),
        }
    }

    fn after(k: Option<&Key>) -> i64 {
        k.map(|k| match k.0[0] {
            Value::Int(i) => i,
            _ => unreachable!(),
        })
        .unwrap_or(i64::MIN)
    }

    struct Src(Vec<i64>);

    impl Source for Src {
        fn discover(&mut self, _: &StreamConfig, _: Mode) -> Result<Schema> {
            Ok(Schema {
                columns: vec![Column {
                    name: "id".into(),
                    ty: LogicalType::Int,
                    nullable: false,
                    native_type: "bigint".into(),
                }],
                key: vec![0],
            })
        }
        fn read(&mut self, b: &StreamBinding, _: Mode, from: &Position, limit: usize) -> Result<ReadBatch> {
            let k = key_from_position(b, from.get("after"))?;
            let rows = self.scan(b, k.as_ref(), limit)?;
            let next = match rows.last() {
                Some(r) => Position(json!({"after": [id(r)]})),
                None => from.clone(),
            };
            Ok(ReadBatch {
                exhausted: rows.len() < limit,
                changes: rows.into_iter().map(|record| Change::upsert(b.index, record)).collect(),
                next,
            })
        }
        fn scan(&mut self, _: &StreamBinding, a: Option<&Key>, limit: usize) -> Result<Vec<Record>> {
            Ok(self
                .0
                .iter()
                .filter(|&&i| i > after(a))
                .take(limit)
                .map(|&i| rec(i))
                .collect())
        }
    }

    /// A destination whose scan orders integer keys as text ("10" < "9"), like a key column of another type.
    #[derive(Default)]
    struct TextOrderedDst {
        rows: BTreeMap<i64, Record>,
        checkpoint: Option<Position>,
        /// Declares `parallel_apply` and records lock calls ("+name" / "-name").
        parallel: Option<Arc<Mutex<Vec<String>>>>,
        panic_in_prepare: bool,
    }

    impl Destination for TextOrderedDst {
        fn capabilities(&self) -> Capabilities {
            Capabilities {
                transactional: true,
                idempotent: true,
                exclusive_lock: true,
                conflict_detection: false,
                parallel_apply: self.parallel.is_some(),
                latest_wins: false,
            }
        }
        fn lock(&mut self, name: &str) -> Result<()> {
            if let Some(calls) = &self.parallel {
                calls.lock().unwrap().push(format!("+{name}"));
            }
            Ok(())
        }
        fn unlock(&mut self, name: &str) -> Result<()> {
            if let Some(calls) = &self.parallel {
                calls.lock().unwrap().push(format!("-{name}"));
            }
            Ok(())
        }
        fn prepare(&mut self, _: &str, _: &[StreamBinding]) -> Result<()> {
            assert!(!self.panic_in_prepare, "injected panic");
            Ok(())
        }
        fn read_checkpoint(&mut self, _: &str, _: &str) -> Result<Option<Position>> {
            Ok(self.checkpoint.clone())
        }
        fn apply(&mut self, _: &str, _: &str, _: &[StreamBinding], ch: &[Change], cp: &Position) -> Result<ApplyStats> {
            for c in ch {
                match c.op {
                    Op::Upsert => self.rows.insert(id(&c.record), c.record.clone()),
                    Op::Delete => self.rows.remove(&id(&c.record)),
                };
            }
            self.checkpoint = Some(cp.clone());
            Ok(ApplyStats::default())
        }
        fn clear_checkpoint(&mut self, _: &str, _: &str) -> Result<()> {
            self.checkpoint = None;
            Ok(())
        }
        fn scan(&mut self, _: &StreamBinding, a: Option<&Key>, limit: usize) -> Result<Vec<Record>> {
            let mut keys: Vec<i64> = self.rows.keys().copied().collect();
            keys.sort_by_key(|k| k.to_string());
            let from = after(a).to_string();
            Ok(keys
                .into_iter()
                .filter(|k| a.is_none() || k.to_string() > from)
                .take(limit)
                .map(rec)
                .collect())
        }
    }

    /// The delete sweep must never trust a destination's key order: a destination that orders keys differently
    /// would otherwise make live rows look missing at the source, and delete them.
    #[test]
    fn sweep_refuses_a_destination_that_orders_keys_differently() {
        let cfg = crate::config::parse(
            "version: 1
pipelines:
  - name: p
    source: { kind: postgres, url: \"postgres://u@h/db\", tls: disable }
    destination: { kind: sqlite, path: d.db }
    mode: full
    batch_size: 5
    retry: { max_attempts: 1 }
    streams:
      - { source: t, delete_missing: true }
",
            std::path::Path::new("t.yaml"),
            std::path::Path::new("."),
        )
        .unwrap();
        let ids: Vec<i64> = (1..=12).collect();
        let mut src = Src(ids.clone());
        let mut dst = TextOrderedDst::default();
        let mut state = MemoryState::default();
        let report = Engine::new(
            &cfg.pipelines[0],
            &mut src,
            &mut dst,
            &mut state,
            Logger::new(Format::Text, Level::Error),
        )
        .run(RunOptions::default())
        .unwrap();
        assert_eq!(report.status, RunStatus::Failed);
        let err = report.streams[0].error.clone().unwrap_or_default();
        assert!(err.contains("out of canonical order"), "{err}");
        assert_eq!(dst.rows.keys().copied().collect::<Vec<_>>(), ids, "no row was deleted");
    }

    fn parallel_cfg() -> crate::config::Config {
        crate::config::parse(
            "version: 1
pipelines:
  - name: p
    source: { kind: postgres, url: \"postgres://u@h/db\", tls: disable }
    destination: { kind: sqlite, path: d.db }
    mode: full
    batch_size: 5
    parallelism: 2
    retry: { max_attempts: 1 }
    streams:
      - { source: t1 }
      - { source: t2 }
      - { source: t3 }
",
            std::path::Path::new("t.yaml"),
            std::path::Path::new("."),
        )
        .unwrap()
    }

    /// Runs the parallel pipeline; worker `n` (in factory-call order) is made by `worker(n, calls)`.
    fn run_parallel_with(
        worker: impl Fn(usize, Arc<Mutex<Vec<String>>>) -> Result<TextOrderedDst> + Sync,
    ) -> (RunReport, MemoryState, Vec<String>) {
        let cfg = parallel_cfg();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let made = AtomicUsize::new(0);
        let factory = || -> Result<(Box<dyn Source>, Box<dyn Destination>)> {
            let d = worker(made.fetch_add(1, AtomicOrdering::SeqCst), Arc::clone(&calls))?;
            Ok((Box::new(Src((1..=12).collect())), Box::new(d)))
        };
        let mut src = Src((1..=12).collect());
        let mut dst = TextOrderedDst {
            parallel: Some(Arc::clone(&calls)),
            ..Default::default()
        };
        let mut state = MemoryState::default();
        let report = Engine::new(
            &cfg.pipelines[0],
            &mut src,
            &mut dst,
            &mut state,
            Logger::new(Format::Text, Level::Error),
        )
        .with_workers(&factory)
        .run(RunOptions::default())
        .unwrap();
        let calls = calls.lock().unwrap().clone();
        (report, state, calls)
    }

    fn ok_worker(_: usize, calls: Arc<Mutex<Vec<String>>>) -> Result<TextOrderedDst> {
        Ok(TextOrderedDst {
            parallel: Some(calls),
            ..Default::default()
        })
    }

    #[test]
    fn parallel_streams_are_locked_released_and_reported_in_order() {
        let (r, _, calls) = run_parallel_with(ok_worker);
        assert_eq!(r.status, RunStatus::Succeeded, "{:?}", r.error);
        let names: Vec<_> = r.streams.iter().map(|s| s.stream.as_str()).collect();
        assert_eq!(names, ["t1", "t2", "t3"]);
        assert_eq!(r.stats.records_read, 36);
        for t in ["t1", "t2", "t3"] {
            assert!(
                calls.contains(&format!("+p:{t}")) && calls.contains(&format!("-p:{t}")),
                "{calls:?}"
            );
        }
        assert_eq!(
            calls.iter().filter(|c| *c == "+p").count(),
            2,
            "pipeline lock taken, then re-checked"
        );
    }

    #[test]
    fn a_worker_that_cannot_start_fails_the_run_only_if_streams_were_left() {
        let (r, state, _) = run_parallel_with(|_, _| Err(Error::new(ErrorKind::Connection, "refused")));
        assert_eq!(r.status, RunStatus::Failed);
        assert!(r.error.as_deref().unwrap_or("").contains("refused"), "{:?}", r.error);
        assert_eq!(r.streams.len(), 3, "every stream is reported");
        assert!(
            r.streams
                .iter()
                .all(|s| s.error.as_deref() == Some("not started: a worker could not start"))
        );
        assert_eq!(state.runs.len(), 1, "the run is recorded");

        let (r, _, _) = run_parallel_with(|n, calls| {
            if n == 0 {
                Err(Error::new(ErrorKind::Connection, "refused"))
            } else {
                ok_worker(n, calls)
            }
        });
        assert_eq!(
            r.status,
            RunStatus::Succeeded,
            "the other worker synchronized everything: {:?}",
            r.error
        );
        assert!(r.streams.iter().all(|s| s.error.is_none()));
    }

    #[test]
    fn a_panicking_worker_fails_the_run_and_it_is_still_recorded() {
        let (r, state, _) = run_parallel_with(|n, calls| {
            let mut d = ok_worker(n, calls)?;
            d.panic_in_prepare = true;
            Ok(d)
        });
        assert_eq!(r.status, RunStatus::Failed);
        assert!(r.error.as_deref().unwrap_or("").contains("panicked"), "{:?}", r.error);
        assert_eq!(state.runs.len(), 1);
        assert_eq!(state.runs[0].1, RunStatus::Failed);
    }

    /// Library callers bypass config validation: a hand-built bidirectional pipeline with another policy is refused
    /// before anything is locked or written.
    #[test]
    fn a_bidirectional_pipeline_built_by_hand_needs_latest() {
        let mut cfg = crate::config::parse(
            "version: 1
pipelines:
  - name: p
    source: { kind: postgres, url: \"postgres://u@h/a\", tls: disable }
    destination: { kind: postgres, url: \"postgres://u@h/b\", tls: disable }
    mode: cdc
    cdc: { publication: pub, slot: s, bidirectional: true }
    retry: { max_attempts: 1 }
    streams:
      - { source: t, key: [id] }
",
            std::path::Path::new("t.yaml"),
            std::path::Path::new("."),
        )
        .unwrap();
        let run = |cfg: &crate::config::Config| {
            let mut dst = TextOrderedDst {
                parallel: Some(Arc::default()),
                ..Default::default()
            };
            let r = Engine::new(
                &cfg.pipelines[0],
                &mut Src(vec![1]),
                &mut dst,
                &mut MemoryState::default(),
                Logger::new(Format::Text, Level::Error),
            )
            .run(RunOptions::default())
            .unwrap();
            (r, dst.parallel.unwrap().lock().unwrap().clone())
        };
        let refused = "a bidirectional pipeline needs on_conflict: latest";
        let (r, _) = run(&cfg);
        assert!(!r.error.as_deref().unwrap_or("").contains(refused), "{:?}", r.error);
        for tamper in [
            |s: &mut crate::config::StreamConfig| s.on_conflict = OnConflict::Overwrite,
            |s: &mut crate::config::StreamConfig| s.delete_missing = true,
        ] {
            let mut bad = cfg.clone();
            tamper(&mut bad.pipelines[0].streams[0]);
            let (r, calls) = run(&bad);
            assert_eq!(r.status, RunStatus::Failed);
            assert!(r.error.as_deref().unwrap_or("").contains(refused), "{:?}", r.error);
            assert!(calls.is_empty(), "nothing locked: {calls:?}");
        }
        cfg.pipelines[0].cdc.as_mut().unwrap().bidirectional = false;
        cfg.pipelines[0].streams[0].on_conflict = OnConflict::Overwrite;
        assert!(!run(&cfg).0.error.as_deref().unwrap_or("").contains(refused));
    }
}
