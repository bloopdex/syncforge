//! Fault injection for crash and failure tests. Inactive unless `SYNCFORGE_FAILPOINT` is set, e.g.
//! `after_apply:exit:3` (exit the process abruptly at the 3rd hit of `after_apply`), `before_apply:error:1`
//! (one transient connection error), `latest_resolved:pause` (wait for a line on stdin). The process exit skips
//! every destructor and commit, like a crash or kill.

use crate::{Error, ErrorKind, Result};
use std::sync::Mutex;

/// Exit code of a failpoint-induced crash, so tests can tell it from a real failure.
pub const CRASH_EXIT_CODE: i32 = 86;

static HITS: Mutex<Vec<(String, u32)>> = Mutex::new(Vec::new());

pub fn hit(name: &str) -> Result<()> {
    let Ok(spec) = std::env::var("SYNCFORGE_FAILPOINT") else {
        return Ok(());
    };
    for one in spec.split(',') {
        let mut parts = one.split(':');
        let (Some(fp), Some(action)) = (parts.next(), parts.next()) else {
            continue;
        };
        if fp != name {
            continue;
        }
        let nth: u32 = parts.next().and_then(|n| n.parse().ok()).unwrap_or(1);
        let count = {
            let mut hits = HITS.lock().unwrap_or_else(|p| p.into_inner());
            match hits.iter_mut().find(|(n, _)| n == name) {
                Some((_, c)) => {
                    *c += 1;
                    *c
                }
                None => {
                    hits.push((name.to_string(), 1));
                    1
                }
            }
        };
        let fire = match action {
            // `error` fires on every hit up to nth (a run of transient failures); `exit`/`panic` fire at hit nth.
            "error" => count <= nth,
            _ => count == nth,
        };
        if !fire {
            continue;
        }
        match action {
            "exit" => {
                eprintln!("failpoint {name}: simulated crash");
                std::process::exit(CRASH_EXIT_CODE);
            }
            "panic" => panic!("failpoint {name}"),
            // Holds the process at this point until a line (or EOF) arrives on stdin, so a test can act in between.
            "pause" => {
                eprintln!("failpoint {name}: paused");
                let _ = std::io::stdin().read_line(&mut String::new());
            }
            "error" => {
                return Err(Error::new(
                    ErrorKind::Connection,
                    format!("failpoint {name}: injected failure"),
                ));
            }
            "fatal" => {
                return Err(Error::new(
                    ErrorKind::Database,
                    format!("failpoint {name}: injected failure"),
                ));
            }
            _ => {}
        }
    }
    Ok(())
}
