//! Structured logging: human text or JSON lines on stderr. Callers pass only log-safe fields (no row values, no
//! credentials — key values appear as hashes via `Key::display_safe`).

use std::io::Write;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Level {
    Debug,
    Info,
    Warn,
    Error,
}

impl Level {
    fn as_str(self) -> &'static str {
        match self {
            Level::Debug => "debug",
            Level::Info => "info",
            Level::Warn => "warn",
            Level::Error => "error",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    Text,
    Json,
}

#[derive(Debug, Clone)]
pub struct Logger {
    pub format: Format,
    pub min: Level,
    /// Fields added to every event (pipeline, run).
    pub context: Vec<(String, serde_json::Value)>,
}

pub type Field<'a> = (&'a str, serde_json::Value);

impl Logger {
    pub fn new(format: Format, min: Level) -> Self {
        Logger {
            format,
            min,
            context: Vec::new(),
        }
    }

    pub fn with(&self, key: &str, value: impl Into<serde_json::Value>) -> Logger {
        let mut l = self.clone();
        l.context.retain(|(k, _)| k != key);
        l.context.push((key.to_string(), value.into()));
        l
    }

    pub fn event(&self, level: Level, msg: &str, fields: &[Field<'_>]) {
        if level < self.min {
            return;
        }
        let line = self.render(level, msg, fields);
        let _ = writeln!(std::io::stderr().lock(), "{line}");
    }

    pub fn render(&self, level: Level, msg: &str, fields: &[Field<'_>]) -> String {
        let all = self
            .context
            .iter()
            .map(|(k, v)| (k.as_str(), v))
            .chain(fields.iter().map(|(k, v)| (*k, v)));
        match self.format {
            Format::Json => {
                let mut m = serde_json::Map::new();
                m.insert("ts".into(), now_rfc3339().into());
                m.insert("level".into(), level.as_str().into());
                m.insert("msg".into(), msg.into());
                for (k, v) in all {
                    m.insert(k.to_string(), v.clone());
                }
                serde_json::Value::Object(m).to_string()
            }
            Format::Text => {
                let mut s = format!("{:5} {msg}", level.as_str());
                for (k, v) in all {
                    match v {
                        serde_json::Value::String(t) => s.push_str(&format!(" {k}={t}")),
                        other => s.push_str(&format!(" {k}={other}")),
                    }
                }
                s
            }
        }
    }

    pub fn info(&self, msg: &str, fields: &[Field<'_>]) {
        self.event(Level::Info, msg, fields)
    }
    pub fn warn(&self, msg: &str, fields: &[Field<'_>]) {
        self.event(Level::Warn, msg, fields)
    }
    pub fn error(&self, msg: &str, fields: &[Field<'_>]) {
        self.event(Level::Error, msg, fields)
    }
    pub fn debug(&self, msg: &str, fields: &[Field<'_>]) {
        self.event(Level::Debug, msg, fields)
    }
}

/// UTC timestamp `YYYY-MM-DDTHH:MM:SS.mmmZ` from the system clock (no time-zone database needed).
pub fn now_rfc3339() -> String {
    let d = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let secs = d.as_secs() as i64;
    let (days, rem) = (secs.div_euclid(86_400), secs.rem_euclid(86_400));
    let (y, m, dd) = civil_from_days(days);
    format!(
        "{y:04}-{m:02}-{dd:02}T{:02}:{:02}:{:02}.{:03}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60,
        d.subsec_millis()
    )
}

/// Seconds since the Unix epoch of a timestamp written by [`now_rfc3339`] (`YYYY-MM-DDTHH:MM:SS[.fff]Z`).
pub fn rfc3339_to_unix(s: &str) -> Option<f64> {
    let (date, time) = s.strip_suffix('Z')?.split_once('T')?;
    let mut d = date.splitn(3, '-').map(|p| p.parse::<i64>().ok());
    let (y, m, dd) = (d.next()??, d.next()??, d.next()??);
    let mut t = time.splitn(3, ':');
    let (h, mi) = (t.next()?.parse::<i64>().ok()?, t.next()?.parse::<i64>().ok()?);
    let sec: f64 = t.next()?.parse().ok()?;
    // Hinnant's days-from-civil.
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + dd - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some((days * 86_400 + h * 3600 + mi * 60) as f64 + sec)
}

/// Howard Hinnant's days-from-civil inverse.
fn civil_from_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn civil_dates() {
        assert_eq!(civil_from_days(0), (1970, 1, 1));
        assert_eq!(civil_from_days(20_819), (2027, 1, 1));
        assert_eq!(civil_from_days(-1), (1969, 12, 31));
        assert_eq!(civil_from_days(19_782), (2024, 2, 29));
        assert_eq!(rfc3339_to_unix("1970-01-01T00:00:00Z"), Some(0.0));
        assert_eq!(rfc3339_to_unix("2024-02-29T01:02:03.500Z"), Some(1_709_168_523.5));
        assert_eq!(rfc3339_to_unix("garbage"), None);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs_f64();
        assert!((rfc3339_to_unix(&now_rfc3339()).unwrap() - now).abs() < 2.0);
    }

    #[test]
    fn json_lines_carry_context() {
        let l = Logger::new(Format::Json, Level::Info).with("pipeline", "p1");
        let line = l.render(Level::Warn, "hello", &[("n", 3.into())]);
        let v: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(v["pipeline"], "p1");
        assert_eq!(v["n"], 3);
        assert_eq!(v["level"], "warn");
    }
}
