//! Declarative configuration (docs/configuration.md). The YAML file is parsed strictly (unknown fields and
//! duplicate keys are errors), then validated as a whole: every problem is reported with its path, not only the
//! first one.

use crate::secret::SecretRef;
use crate::{Error, Result};
use serde::Deserialize;
use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// The configuration format version this build reads.
pub const CONFIG_VERSION: u32 = 1;
const MAX_CONFIG_BYTES: u64 = 4 * 1024 * 1024;

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct FileWire {
    version: u32,
    #[serde(default)]
    state: Option<PathBuf>,
    pipelines: Vec<PipelineWire>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct PipelineWire {
    name: String,
    source: EndpointWire,
    destination: EndpointWire,
    mode: String,
    #[serde(default)]
    batch_size: Option<usize>,
    #[serde(default)]
    parallelism: Option<usize>,
    #[serde(default)]
    on_invalid: Option<String>,
    #[serde(default)]
    retry: Option<RetryWire>,
    #[serde(default)]
    cdc: Option<CdcWire>,
    #[serde(default)]
    mask_key_env: Option<String>,
    #[serde(default)]
    mask_key_file: Option<PathBuf>,
    streams: Vec<StreamWire>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct TransformWire {
    #[serde(default)]
    filter: Vec<ConditionWire>,
    #[serde(default)]
    mask: BTreeMap<String, String>,
    #[serde(default)]
    rename: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConditionWire {
    column: String,
    #[serde(default)]
    equals: Option<ScalarWire>,
    #[serde(default, rename = "in")]
    in_: Option<Vec<ScalarWire>>,
    #[serde(default)]
    not_in: Option<Vec<ScalarWire>>,
    #[serde(default)]
    is_null: Option<bool>,
}

/// A filter value; compared with the column value's text form, so numbers and booleans are written plainly.
#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum ScalarWire {
    Bool(bool),
    Int(i64),
    Text(String),
}

impl ScalarWire {
    fn text(self) -> String {
        match self {
            ScalarWire::Bool(b) => b.to_string(),
            ScalarWire::Int(i) => i.to_string(),
            ScalarWire::Text(s) => s,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CdcWire {
    publication: String,
    #[serde(default)]
    slot: Option<String>,
    #[serde(default)]
    bidirectional: Option<bool>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct EndpointWire {
    kind: String,
    #[serde(default)]
    url: Option<String>,
    #[serde(default)]
    path: Option<PathBuf>,
    #[serde(default)]
    password_env: Option<String>,
    #[serde(default)]
    password_file: Option<PathBuf>,
    #[serde(default)]
    tls: Option<String>,
    #[serde(default)]
    ca_file: Option<PathBuf>,
    #[serde(default)]
    connect_timeout_secs: Option<u64>,
    #[serde(default)]
    statement_timeout_secs: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RetryWire {
    #[serde(default)]
    max_attempts: Option<u32>,
    #[serde(default)]
    initial_backoff_ms: Option<u64>,
    #[serde(default)]
    max_backoff_ms: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct StreamWire {
    source: String,
    #[serde(default)]
    destination: Option<String>,
    #[serde(default)]
    key: Option<Vec<String>>,
    #[serde(default)]
    columns: Option<Vec<String>>,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    lookback_secs: Option<u64>,
    #[serde(default)]
    delete_missing: Option<bool>,
    #[serde(default)]
    soft_delete_column: Option<String>,
    #[serde(default)]
    transform: Option<TransformWire>,
    #[serde(default)]
    on_conflict: Option<String>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    pub path: PathBuf,
    pub state: PathBuf,
    pub pipelines: Vec<PipelineConfig>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Mode {
    Full,
    Incremental,
    /// A snapshot, then the source's change log (PostgreSQL: a logical replication slot).
    Cdc,
}

impl Mode {
    pub fn as_str(self) -> &'static str {
        match self {
            Mode::Full => "full",
            Mode::Incremental => "incremental",
            Mode::Cdc => "cdc",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum OnInvalid {
    /// Stop the stream at the first invalid record (default: nothing is skipped without an operator decision).
    Fail,
    /// Record the invalid record in the dead-letter table with its reason and continue.
    DeadLetter,
}

/// What a stream does when the destination row changed since SyncForge last wrote it (ADR-009).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum OnConflict {
    /// The destination is a replica: write the change (no detection, no bookkeeping).
    #[default]
    Overwrite,
    /// Stop the stream, leaving the destination row as it is.
    Fail,
    /// Leave the destination row as it is, record the conflict in the dead-letter table and continue.
    DeadLetter,
    /// CDC only: the most recent write wins, by commit time; deletes always win (ADR-011).
    Latest,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsMode {
    Disable,
    Require,
    VerifyFull,
}

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Endpoint {
    pub kind: String,
    pub url: Option<String>,
    pub path: Option<PathBuf>,
    pub password: Option<SecretRef>,
    pub tls: TlsMode,
    pub ca_file: Option<PathBuf>,
    pub connect_timeout: Duration,
    pub statement_timeout: Duration,
}

impl Endpoint {
    /// An endpoint of `kind` with the configuration file's defaults; set `url` or `path` and the rest as needed.
    pub fn new(kind: impl Into<String>) -> Endpoint {
        Endpoint {
            kind: kind.into(),
            url: None,
            path: None,
            password: None,
            tls: TlsMode::VerifyFull,
            ca_file: None,
            connect_timeout: Duration::from_secs(10),
            statement_timeout: Duration::from_secs(300),
        }
    }

    /// Log-safe description (the URL never carries a password: validation refuses one).
    pub fn describe(&self) -> String {
        match (&self.url, &self.path) {
            (Some(u), _) => format!("{} {}", self.kind, crate::secret::redact_url(u)),
            (None, Some(p)) => format!("{} {}", self.kind, p.display()),
            _ => self.kind.clone(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct RetryPolicy {
    pub max_attempts: u32,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        RetryPolicy {
            max_attempts: 5,
            initial_backoff: Duration::from_millis(200),
            max_backoff: Duration::from_secs(10),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct StreamConfig {
    /// Source object, e.g. `public.orders` or `orders`.
    pub source: String,
    /// Destination object; defaults to the source name.
    pub destination: String,
    /// Key columns; defaults to the source primary key.
    pub key: Option<Vec<String>>,
    /// Columns to synchronize; defaults to every source column.
    pub columns: Option<Vec<String>>,
    pub cursor: Option<String>,
    /// Re-read window at the start of each incremental run; `None` = connector default (temporal cursors: 300 s,
    /// integer cursors: 0).
    pub lookback: Option<Duration>,
    pub delete_missing: bool,
    pub soft_delete_column: Option<String>,
    pub transform: TransformConfig,
    pub on_conflict: OnConflict,
}

/// Applied in this order to each source row: filter, mask, rename. Every name is a source column name.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct TransformConfig {
    /// Rows must pass every condition; an upserted row that does not is deleted from the destination.
    pub filter: Vec<Condition>,
    pub mask: Vec<(String, Mask)>,
    /// Source column → destination column.
    pub rename: Vec<(String, String)>,
}

impl TransformConfig {
    pub fn is_empty(&self) -> bool {
        self.filter.is_empty() && self.mask.is_empty() && self.rename.is_empty()
    }
    /// Stable description, recorded so that a run can tell the transform changed since rows were written.
    pub fn fingerprint(&self) -> String {
        format!("{:?}", (&self.filter, &self.mask, &self.rename))
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Condition {
    pub column: String,
    pub test: Test,
}

/// Compares the value's text form (`NULL` matches only `IsNull(true)`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Test {
    In(Vec<String>),
    NotIn(Vec<String>),
    IsNull(bool),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Mask {
    /// Keyed BLAKE3 of the value (64 hex characters): equal values stay equal, the value is not recoverable
    /// without the key. `NULL` stays `NULL`.
    Hash,
    /// `NULL`.
    Redact,
}

#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct PipelineConfig {
    pub name: String,
    pub source: Endpoint,
    pub destination: Endpoint,
    pub mode: Mode,
    pub batch_size: usize,
    /// Streams synchronized at once, each with its own source and destination sessions (1 = one after another).
    pub parallelism: usize,
    pub on_invalid: OnInvalid,
    pub retry: RetryPolicy,
    /// Set exactly when `mode` is `cdc`.
    pub cdc: Option<CdcConfig>,
    /// Key for `mask: hash` transforms.
    pub mask_key: Option<SecretRef>,
    pub streams: Vec<StreamConfig>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct CdcConfig {
    /// A publication the user created on the source, covering every stream's table.
    pub publication: String,
    /// The replication slot SyncForge owns: created by the first run, removed by `syncforge drop-slot`.
    pub slot: String,
    /// One of two pipelines that write each other's database (ADR-011): the change log leaves out changes the
    /// other direction applied, and every stream resolves conflicts with `on_conflict: latest`.
    pub bidirectional: bool,
}

impl StreamConfig {
    /// A stream of `source` into the object of the same name, with the configuration file's defaults.
    pub fn new(source: impl Into<String>) -> StreamConfig {
        let source = source.into();
        StreamConfig {
            destination: source.clone(),
            source,
            key: None,
            columns: None,
            cursor: None,
            lookback: None,
            delete_missing: false,
            soft_delete_column: None,
            transform: TransformConfig::default(),
            on_conflict: OnConflict::default(),
        }
    }
}

impl PipelineConfig {
    /// A pipeline with the configuration file's defaults (batch size 1000, parallelism 1, default retries).
    /// Library users get the same validation by building the file text and calling `config::parse`.
    pub fn new(
        name: impl Into<String>,
        source: Endpoint,
        destination: Endpoint,
        mode: Mode,
        streams: Vec<StreamConfig>,
    ) -> PipelineConfig {
        PipelineConfig {
            name: name.into(),
            source,
            destination,
            mode,
            batch_size: 1000,
            parallelism: 1,
            on_invalid: OnInvalid::Fail,
            retry: RetryPolicy::default(),
            cdc: None,
            mask_key: None,
            streams,
        }
    }
}

impl CdcConfig {
    pub fn new(publication: impl Into<String>, slot: impl Into<String>) -> CdcConfig {
        CdcConfig {
            publication: publication.into(),
            slot: slot.into(),
            bidirectional: false,
        }
    }
}

/// A lowercase SQL name, usable unquoted in pgoutput's option list.
fn is_plain_name(s: &str) -> bool {
    (1..=63).contains(&s.len())
        && s.starts_with(|c: char| c.is_ascii_lowercase() || c == '_')
        && s.chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// Known connector kinds and what they can be used as.
pub const SOURCE_KINDS: &[&str] = &["postgres"];
pub const DESTINATION_KINDS: &[&str] = &["postgres", "sqlite"];

fn is_identifier(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 63
        && s.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        && !s.starts_with('-')
}

/// Loads and validates a configuration file. Relative paths inside it resolve against its directory.
pub fn load(path: &Path) -> Result<Config> {
    let meta = std::fs::metadata(path).map_err(|e| Error::config(format!("cannot read {}: {e}", path.display())))?;
    if meta.len() > MAX_CONFIG_BYTES {
        return Err(Error::config(format!(
            "{} is larger than {} bytes",
            path.display(),
            MAX_CONFIG_BYTES
        )));
    }
    let text =
        std::fs::read_to_string(path).map_err(|e| Error::config(format!("cannot read {}: {e}", path.display())))?;
    let base = path.parent().unwrap_or(Path::new("."));
    parse(&text, path, base)
}

pub fn parse(text: &str, path: &Path, base: &Path) -> Result<Config> {
    let cfg = noyalib::ParserConfig::new().duplicate_key_policy(noyalib::DuplicateKeyPolicy::Error);
    let wire: FileWire = noyalib::from_str_with_config(text, &cfg)
        .map_err(|e| Error::config(format!("{}: invalid configuration: {e}", path.display())))?;
    let mut errors = Vec::new();
    let config = validate(wire, path, base, &mut errors);
    if errors.is_empty() {
        Ok(config)
    } else {
        let list = errors.iter().map(|e| format!("  - {e}")).collect::<Vec<_>>().join("\n");
        Err(Error::config(format!(
            "{} has {} problem(s):\n{list}",
            path.display(),
            errors.len()
        )))
    }
}

fn resolve(base: &Path, p: PathBuf) -> PathBuf {
    if p.is_absolute() { p } else { base.join(p) }
}

fn validate(w: FileWire, path: &Path, base: &Path, errors: &mut Vec<String>) -> Config {
    if w.version != CONFIG_VERSION {
        errors.push(format!(
            "version: this build reads configuration version {CONFIG_VERSION}, the file declares {}",
            w.version
        ));
    }
    if w.pipelines.is_empty() {
        errors.push("pipelines: at least one pipeline is required".into());
    }
    let mut names = HashSet::new();
    let mut pipelines = Vec::new();
    for (i, p) in w.pipelines.into_iter().enumerate() {
        let at = format!("pipelines[{i}]");
        if !is_identifier(&p.name) {
            errors.push(format!(
                "{at}.name: '{}' must be 1-63 characters of letters, digits, '_' or '-'",
                p.name
            ));
        }
        if !names.insert(p.name.clone()) {
            errors.push(format!("{at}.name: duplicate pipeline name '{}'", p.name));
        }
        let source = endpoint(p.source, &format!("{at}.source"), SOURCE_KINDS, base, errors);
        let destination = endpoint(
            p.destination,
            &format!("{at}.destination"),
            DESTINATION_KINDS,
            base,
            errors,
        );
        let mode = match p.mode.as_str() {
            "full" => Mode::Full,
            "incremental" => Mode::Incremental,
            "cdc" => Mode::Cdc,
            other => {
                errors.push(format!(
                    "{at}.mode: unknown mode '{other}' (expected full, incremental or cdc)"
                ));
                Mode::Full
            }
        };
        let batch_size = p.batch_size.unwrap_or(1000);
        if !(1..=100_000).contains(&batch_size) {
            errors.push(format!("{at}.batch_size: must be between 1 and 100000"));
        }
        let parallelism = p.parallelism.unwrap_or(1);
        if !(1..=64).contains(&parallelism) {
            errors.push(format!("{at}.parallelism: must be between 1 and 64"));
        } else if parallelism > 1 && mode == Mode::Cdc {
            errors.push(format!(
                "{at}.parallelism: cdc applies one ordered change log; parallelism applies to full and incremental"
            ));
        }
        let on_invalid = match p.on_invalid.as_deref() {
            None | Some("fail") => OnInvalid::Fail,
            Some("dead_letter") => OnInvalid::DeadLetter,
            Some(o) => {
                errors.push(format!(
                    "{at}.on_invalid: unknown policy '{o}' (expected fail or dead_letter)"
                ));
                OnInvalid::Fail
            }
        };
        let cdc = match (mode, p.cdc) {
            (Mode::Cdc, Some(c)) => {
                let slot = c.slot.unwrap_or_else(|| {
                    let mut s = format!("syncforge_{}", p.name.to_ascii_lowercase().replace('-', "_"));
                    s.truncate(63);
                    s
                });
                for (field, v) in [("publication", &c.publication), ("slot", &slot)] {
                    if !is_plain_name(v) {
                        errors.push(format!(
                            "{at}.cdc.{field}: '{v}' must be 1-63 lowercase letters, digits or '_', not starting with a digit"
                        ));
                    }
                }
                Some(CdcConfig {
                    publication: c.publication,
                    slot,
                    bidirectional: c.bidirectional.unwrap_or(false),
                })
            }
            (Mode::Cdc, None) => {
                errors.push(format!("{at}.cdc: mode cdc needs a cdc block naming the publication"));
                None
            }
            (_, Some(_)) => {
                errors.push(format!("{at}.cdc: only mode cdc uses a cdc block"));
                None
            }
            (_, None) => None,
        };
        let mut retry = RetryPolicy::default();
        if let Some(r) = p.retry {
            if let Some(n) = r.max_attempts {
                if !(1..=100).contains(&n) {
                    errors.push(format!("{at}.retry.max_attempts: must be between 1 and 100"));
                }
                retry.max_attempts = n;
            }
            if let Some(ms) = r.initial_backoff_ms {
                retry.initial_backoff = Duration::from_millis(ms);
            }
            if let Some(ms) = r.max_backoff_ms {
                retry.max_backoff = Duration::from_millis(ms);
            }
            if retry.initial_backoff > retry.max_backoff {
                errors.push(format!("{at}.retry: initial_backoff_ms exceeds max_backoff_ms"));
            }
        }
        if p.streams.is_empty() {
            errors.push(format!("{at}.streams: at least one stream is required"));
        }
        let bidirectional = cdc.as_ref().is_some_and(|c| c.bidirectional);
        let mut dests = HashSet::new();
        let mut streams = Vec::new();
        for (j, s) in p.streams.into_iter().enumerate() {
            let sat = format!("{at}.streams[{j}]");
            let destination = s.destination.unwrap_or_else(|| s.source.clone());
            if s.source.trim().is_empty() {
                errors.push(format!("{sat}.source: must not be empty"));
            }
            if !dests.insert(destination.clone()) {
                errors.push(format!(
                    "{sat}.destination: '{destination}' is already the destination of another stream"
                ));
            }
            match mode {
                Mode::Incremental if s.cursor.is_none() => {
                    errors.push(format!("{sat}.cursor: incremental mode needs a cursor column"))
                }
                Mode::Full | Mode::Cdc if s.cursor.is_some() => {
                    errors.push(format!("{sat}.cursor: only incremental mode uses a cursor"))
                }
                _ => {}
            }
            if mode == Mode::Incremental && s.delete_missing == Some(true) {
                errors.push(format!(
                    "{sat}.delete_missing: only full mode can detect deletes by absence (use soft_delete_column)"
                ));
            }
            if mode != Mode::Incremental && s.soft_delete_column.is_some() {
                errors.push(format!("{sat}.soft_delete_column: only incremental mode uses it"));
            }
            if mode == Mode::Cdc && s.lookback_secs.is_some() {
                errors.push(format!("{sat}.lookback_secs: only incremental mode uses it"));
            }
            match s.on_conflict.as_deref() {
                Some("latest") if mode != Mode::Cdc => errors.push(format!(
                    "{sat}.on_conflict: latest compares commit times, which only mode cdc reads"
                )),
                Some(o) if bidirectional && o != "latest" => errors.push(format!(
                    "{sat}.on_conflict: a bidirectional pipeline resolves conflicts with latest, not {o}"
                )),
                _ => {}
            }
            if bidirectional && s.delete_missing == Some(true) {
                errors.push(format!(
                    "{sat}.delete_missing: a bidirectional snapshot must not delete rows the other database has"
                ));
            }
            if bidirectional
                && s.transform
                    .as_ref()
                    .is_some_and(|t| !(t.filter.is_empty() && t.mask.is_empty() && t.rename.is_empty()))
            {
                errors.push(format!(
                    "{sat}.transform: a bidirectional pipeline copies rows unchanged; transformed rows would be sent back"
                ));
            }
            if let Some(k) = &s.key
                && k.is_empty()
            {
                errors.push(format!("{sat}.key: must list at least one column"));
            }
            if let (Some(cols), Some(key)) = (&s.columns, &s.key) {
                for k in key {
                    if !cols.contains(k) {
                        errors.push(format!("{sat}.key: key column '{k}' is not in columns"));
                    }
                }
            }
            streams.push(StreamConfig {
                source: s.source,
                destination,
                key: s.key,
                columns: s.columns,
                cursor: s.cursor,
                lookback: s.lookback_secs.map(Duration::from_secs),
                delete_missing: s.delete_missing.unwrap_or(false),
                soft_delete_column: s.soft_delete_column,
                transform: transform(s.transform.unwrap_or_default(), &format!("{sat}.transform"), errors),
                on_conflict: match s.on_conflict.as_deref() {
                    None if bidirectional => OnConflict::Latest,
                    None | Some("overwrite") => OnConflict::Overwrite,
                    Some("fail") => OnConflict::Fail,
                    Some("dead_letter") => OnConflict::DeadLetter,
                    Some("latest") => OnConflict::Latest,
                    Some(o) => {
                        errors.push(format!(
                            "{sat}.on_conflict: unknown policy '{o}' (expected overwrite, fail, dead_letter or latest)"
                        ));
                        OnConflict::Overwrite
                    }
                },
            });
        }
        let mask_key = match (p.mask_key_env, p.mask_key_file) {
            (Some(_), Some(_)) => {
                errors.push(format!("{at}: set mask_key_env or mask_key_file, not both"));
                None
            }
            (Some(v), None) => Some(SecretRef::Env(v)),
            (None, Some(f)) => Some(SecretRef::File(resolve(base, f))),
            (None, None) => None,
        };
        let hashes = streams
            .iter()
            .any(|s| s.transform.mask.iter().any(|(_, m)| *m == Mask::Hash));
        if hashes && mask_key.is_none() {
            errors.push(format!("{at}: mask hash needs mask_key_env or mask_key_file"));
        }
        pipelines.push(PipelineConfig {
            name: p.name,
            source,
            destination,
            mode,
            batch_size,
            parallelism,
            on_invalid,
            retry,
            cdc,
            mask_key,
            streams,
        });
    }
    Config {
        path: path.to_path_buf(),
        state: resolve(base, w.state.unwrap_or_else(|| PathBuf::from(".syncforge/state.db"))),
        pipelines,
    }
}

fn transform(t: TransformWire, at: &str, errors: &mut Vec<String>) -> TransformConfig {
    let mut filter = Vec::new();
    for (i, c) in t.filter.into_iter().enumerate() {
        let list = |v: Vec<ScalarWire>, field: &str, errors: &mut Vec<String>| {
            if v.is_empty() {
                errors.push(format!("{at}.filter[{i}].{field}: must list at least one value"));
            }
            v.into_iter().map(ScalarWire::text).collect()
        };
        let tests: Vec<Test> = [
            c.equals.map(|v| Test::In(vec![v.text()])),
            c.in_.map(|v| Test::In(list(v, "in", errors))),
            c.not_in.map(|v| Test::NotIn(list(v, "not_in", errors))),
            c.is_null.map(Test::IsNull),
        ]
        .into_iter()
        .flatten()
        .collect();
        match <[Test; 1]>::try_from(tests) {
            Ok([test]) => filter.push(Condition { column: c.column, test }),
            Err(_) => errors.push(format!(
                "{at}.filter[{i}]: give exactly one of equals, in, not_in or is_null"
            )),
        }
    }
    let mut mask = Vec::new();
    for (column, m) in t.mask {
        match m.as_str() {
            "hash" => mask.push((column, Mask::Hash)),
            "redact" => mask.push((column, Mask::Redact)),
            o => errors.push(format!(
                "{at}.mask.{column}: unknown mask '{o}' (expected hash or redact)"
            )),
        }
    }
    let mut targets = HashSet::new();
    for (from, to) in &t.rename {
        if to.is_empty() || to.len() > 63 {
            errors.push(format!("{at}.rename.{from}: the new name must be 1-63 characters"));
        }
        if !targets.insert(to) {
            errors.push(format!(
                "{at}.rename.{from}: '{to}' is already the new name of another column"
            ));
        }
    }
    TransformConfig {
        filter,
        mask,
        rename: t.rename.into_iter().collect(),
    }
}

fn endpoint(e: EndpointWire, at: &str, kinds: &[&str], base: &Path, errors: &mut Vec<String>) -> Endpoint {
    if !kinds.contains(&e.kind.as_str()) {
        errors.push(format!(
            "{at}.kind: unknown connector '{}' (expected one of: {})",
            e.kind,
            kinds.join(", ")
        ));
    }
    if let Some(u) = &e.url
        && crate::secret::redact_url(u) != *u
    {
        errors.push(format!(
            "{at}.url: must not contain a password; use password_env or password_file"
        ));
    }
    let server = e.kind == "postgres";
    if server {
        match &e.url {
            None => errors.push(format!("{at}.url: required for {}", e.kind)),
            Some(u) => {
                if !u.starts_with("postgres://") && !u.starts_with("postgresql://") {
                    errors.push(format!("{at}.url: must start with postgres://"));
                }
            }
        }
        if e.path.is_some() {
            errors.push(format!("{at}.path: not used by {}", e.kind));
        }
    } else if e.kind == "sqlite" {
        if e.path.is_none() {
            errors.push(format!("{at}.path: required for sqlite"));
        }
        if e.url.is_some() || e.password_env.is_some() || e.password_file.is_some() || e.tls.is_some() {
            errors.push(format!("{at}: sqlite takes only a path"));
        }
    }
    let password = match (e.password_env, e.password_file) {
        (Some(_), Some(_)) => {
            errors.push(format!("{at}: set password_env or password_file, not both"));
            None
        }
        (Some(v), None) => Some(SecretRef::Env(v)),
        (None, Some(f)) => Some(SecretRef::File(resolve(base, f))),
        (None, None) => None,
    };
    let tls = match e.tls.as_deref() {
        None | Some("verify-full") => TlsMode::VerifyFull,
        Some("require") => TlsMode::Require,
        Some("disable") => TlsMode::Disable,
        Some(o) => {
            errors.push(format!(
                "{at}.tls: unknown mode '{o}' (expected verify-full, require or disable)"
            ));
            TlsMode::VerifyFull
        }
    };
    if e.ca_file.is_some() && tls != TlsMode::VerifyFull {
        errors.push(format!("{at}.ca_file: only used with tls: verify-full"));
    }
    Endpoint {
        kind: e.kind,
        url: e.url,
        path: e.path.map(|p| resolve(base, p)),
        password,
        tls,
        ca_file: e.ca_file.map(|p| resolve(base, p)),
        connect_timeout: Duration::from_secs(e.connect_timeout_secs.unwrap_or(10)),
        statement_timeout: Duration::from_secs(e.statement_timeout_secs.unwrap_or(300)),
    }
}

impl Config {
    pub fn pipeline(&self, name: &str) -> Result<&PipelineConfig> {
        self.pipelines.iter().find(|p| p.name == name).ok_or_else(|| {
            let names: Vec<_> = self.pipelines.iter().map(|p| p.name.as_str()).collect();
            Error::config(format!("no pipeline named '{name}' (configured: {})", names.join(", ")))
        })
    }

    /// The named pipeline, or the only one when no name is given.
    pub fn pipeline_or_only(&self, name: Option<&str>) -> Result<&PipelineConfig> {
        match (name, self.pipelines.as_slice()) {
            (Some(n), _) => self.pipeline(n),
            (None, [only]) => Ok(only),
            (None, _) => Err(Error::config(
                "several pipelines are configured; choose one with --pipeline",
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_str(s: &str) -> Result<Config> {
        parse(s, Path::new("t.yaml"), Path::new("/base"))
    }

    const OK: &str = r#"
version: 1
pipelines:
  - name: orders
    source: { kind: postgres, url: "postgres://app@db/shop", password_env: PW, tls: disable }
    destination: { kind: sqlite, path: out.db }
    mode: incremental
    streams:
      - { source: public.orders, cursor: updated_at, key: [id] }
"#;

    #[test]
    fn valid_config_loads_with_defaults() {
        let c = parse_str(OK).unwrap();
        let p = &c.pipelines[0];
        assert_eq!(p.batch_size, 1000);
        assert_eq!(p.parallelism, 1);
        assert_eq!(p.on_invalid, OnInvalid::Fail);
        assert_eq!(p.streams[0].destination, "public.orders");
        assert_eq!(p.streams[0].lookback, None);
        assert_eq!(p.destination.path.as_deref(), Some(Path::new("/base/out.db")));
        assert_eq!(c.state, Path::new("/base/.syncforge/state.db"));
    }

    #[test]
    fn pipeline_may_be_omitted_only_when_there_is_one() {
        let mut c = parse_str(OK).unwrap();
        assert_eq!(c.pipeline_or_only(None).unwrap().name, c.pipelines[0].name);
        c.pipelines.push(c.pipelines[0].clone());
        assert_eq!(c.pipeline_or_only(None).unwrap_err().kind, crate::ErrorKind::Config);
        assert!(c.pipeline_or_only(Some("nope")).is_err());
    }

    #[test]
    fn all_problems_are_reported_together() {
        let bad = r#"
version: 2
pipelines:
  - name: "bad name"
    source: { kind: mysql, url: "postgres://u:secret@h/db" }
    destination: { kind: sqlite }
    mode: sometimes
    batch_size: 0
    parallelism: 0
    streams: []
"#;
        let e = parse_str(bad).unwrap_err().message;
        for needle in [
            "version",
            "name",
            "unknown connector 'mysql'",
            "must not contain a password",
            "path: required",
            "unknown mode",
            "batch_size",
            "parallelism",
            "at least one stream",
        ] {
            assert!(e.contains(needle), "missing {needle:?} in {e}");
        }
        assert!(!e.contains("secret"), "password leaked into the error: {e}");
    }

    #[test]
    fn parallelism_is_for_full_and_incremental() {
        let s = OK.replace("    mode: incremental\n", "    mode: incremental\n    parallelism: 4\n");
        assert_eq!(parse_str(&s).unwrap().pipelines[0].parallelism, 4);
        let s = OK
            .replace(
                "    mode: incremental\n",
                "    mode: cdc\n    parallelism: 2\n    cdc: { publication: p }\n",
            )
            .replace("cursor: updated_at, ", "");
        let e = parse_str(&s).unwrap_err().message;
        assert!(e.contains("parallelism: cdc applies one ordered change log"), "{e}");
    }

    #[test]
    fn bidirectional_resolves_by_latest_and_refuses_what_would_echo_or_destroy() {
        let cdc = |extra: &str, stream: &str| {
            OK.replace(
                "    mode: incremental\n",
                &format!("    mode: cdc\n    cdc: {{ publication: p{extra} }}\n"),
            )
            .replace("cursor: updated_at, key: [id]", stream)
        };
        let c = parse_str(&cdc(", bidirectional: true", "key: [id]")).unwrap();
        assert!(c.pipelines[0].cdc.as_ref().unwrap().bidirectional);
        assert_eq!(c.pipelines[0].streams[0].on_conflict, OnConflict::Latest);
        let c = parse_str(&cdc("", "key: [id], on_conflict: latest")).unwrap();
        assert!(!c.pipelines[0].cdc.as_ref().unwrap().bidirectional);
        assert_eq!(c.pipelines[0].streams[0].on_conflict, OnConflict::Latest);
        let e = parse_str(&cdc(
            ", bidirectional: true",
            "key: [id], on_conflict: fail, delete_missing: true, transform: { rename: { a: b } }",
        ))
        .unwrap_err()
        .message;
        assert!(e.contains("resolves conflicts with latest, not fail"), "{e}");
        assert!(e.contains("must not delete rows the other database has"), "{e}");
        assert!(e.contains("transformed rows would be sent back"), "{e}");
        let e = parse_str(&OK.replace("key: [id]", "key: [id], on_conflict: latest"))
            .unwrap_err()
            .message;
        assert!(
            e.contains("latest compares commit times, which only mode cdc reads"),
            "{e}"
        );
    }

    #[test]
    fn duplicate_keys_and_unknown_fields_are_errors() {
        assert!(parse_str("version: 1\nversion: 1\npipelines: []").is_err());
        assert!(parse_str("version: 1\npipelines: []\nextra: 1").is_err());
    }

    #[test]
    fn incremental_requires_cursor_and_forbids_delete_missing() {
        let s = OK
            .replace("cursor: updated_at, ", "")
            .replace("key: [id]", "key: [id], delete_missing: true");
        let e = parse_str(&s).unwrap_err().message;
        assert!(e.contains("needs a cursor"), "{e}");
        assert!(e.contains("delete_missing"), "{e}");
    }
}

#[cfg(test)]
mod transform_tests {
    use super::*;

    const BASE: &str = r#"
version: 1
pipelines:
  - name: p
    source: { kind: postgres, url: "postgres://app@db/shop", tls: disable }
    destination: { kind: sqlite, path: out.db }
    mode: full
"#;

    fn parse_with(rest: &str) -> Result<Config> {
        parse(&format!("{BASE}{rest}"), Path::new("t.yaml"), Path::new("/base"))
    }

    #[test]
    fn transforms_parse_with_plain_scalars() {
        let c = parse_with(
            r#"    mask_key_env: MASK_KEY
    streams:
      - source: users
        transform:
          filter:
            - { column: region, in: [eu, uk] }
            - { column: tier, equals: 3 }
            - { column: active, equals: true }
            - { column: deleted_at, is_null: true }
          mask: { email: hash, phone: redact }
          rename: { email: email_hash }
"#,
        )
        .unwrap();
        let t = &c.pipelines[0].streams[0].transform;
        assert_eq!(
            t.filter.iter().map(|c| c.test.clone()).collect::<Vec<_>>(),
            vec![
                Test::In(vec!["eu".into(), "uk".into()]),
                Test::In(vec!["3".into()]),
                Test::In(vec!["true".into()]),
                Test::IsNull(true)
            ]
        );
        assert_eq!(
            t.mask,
            vec![("email".into(), Mask::Hash), ("phone".into(), Mask::Redact)]
        );
        assert_eq!(t.rename, vec![("email".into(), "email_hash".into())]);
        assert_eq!(c.pipelines[0].mask_key, Some(SecretRef::Env("MASK_KEY".into())));
    }

    #[test]
    fn bad_transforms_are_reported_together() {
        let e = parse_with(
            r#"    streams:
      - source: users
        transform:
          filter:
            - { column: a, equals: 1, in: [2] }
            - { column: b }
            - { column: c, in: [] }
          mask: { email: hash, x: scramble }
          rename: { a: z, b: z }
"#,
        )
        .unwrap_err()
        .message;
        for want in [
            "filter[0]: give exactly one",
            "filter[1]: give exactly one",
            "filter[2].in: must list at least one value",
            "mask.x: unknown mask 'scramble'",
            "rename.b: 'z' is already the new name",
            "mask hash needs mask_key_env or mask_key_file",
        ] {
            assert!(e.contains(want), "missing {want:?} in {e}");
        }
    }
}
