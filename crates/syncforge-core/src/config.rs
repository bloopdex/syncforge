//! Declarative configuration (docs/configuration.md). The YAML file is parsed strictly (unknown fields and
//! duplicate keys are errors), then validated as a whole: every problem is reported with its path, not only the
//! first one.

use crate::secret::SecretRef;
use crate::{Error, Result};
use serde::Deserialize;
use std::collections::HashSet;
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
    on_invalid: Option<String>,
    #[serde(default)]
    retry: Option<RetryWire>,
    #[serde(default)]
    cdc: Option<CdcWire>,
    streams: Vec<StreamWire>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CdcWire {
    publication: String,
    #[serde(default)]
    slot: Option<String>,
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
}

#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    pub path: PathBuf,
    pub state: PathBuf,
    pub pipelines: Vec<PipelineConfig>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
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
pub enum OnInvalid {
    /// Stop the stream at the first invalid record (default: nothing is skipped without an operator decision).
    Fail,
    /// Record the invalid record in the dead-letter table with its reason and continue.
    DeadLetter,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsMode {
    Disable,
    Require,
    VerifyFull,
}

#[derive(Debug, Clone, PartialEq)]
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
}

#[derive(Debug, Clone, PartialEq)]
pub struct PipelineConfig {
    pub name: String,
    pub source: Endpoint,
    pub destination: Endpoint,
    pub mode: Mode,
    pub batch_size: usize,
    pub on_invalid: OnInvalid,
    pub retry: RetryPolicy,
    /// Set exactly when `mode` is `cdc`.
    pub cdc: Option<CdcConfig>,
    pub streams: Vec<StreamConfig>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcConfig {
    /// A publication the user created on the source, covering every stream's table.
    pub publication: String,
    /// The replication slot SyncForge owns: created by the first run, removed by `syncforge drop-slot`.
    pub slot: String,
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
            });
        }
        pipelines.push(PipelineConfig {
            name: p.name,
            source,
            destination,
            mode,
            batch_size,
            on_invalid,
            retry,
            cdc,
            streams,
        });
    }
    Config {
        path: path.to_path_buf(),
        state: resolve(base, w.state.unwrap_or_else(|| PathBuf::from(".syncforge/state.db"))),
        pipelines,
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
            "at least one stream",
        ] {
            assert!(e.contains(needle), "missing {needle:?} in {e}");
        }
        assert!(!e.contains("secret"), "password leaked into the error: {e}");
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
