//! A lazily (re)connecting session with an optional server-side cursor ("portal").
//!
//! Ordered reads use one `DECLARE … CURSOR` in a `REPEATABLE READ READ ONLY` transaction per run and `FETCH` per
//! batch: the server sorts once per run instead of once per page (docs/performance.md, finding P1 — text keys
//! ordered `COLLATE "C"` cannot use a default-collation index, so per-page `ORDER BY … LIMIT` re-sorted the whole
//! remainder every page), and a full copy reads one consistent snapshot.

use crate::{connect, pg_error};
use postgres::{Client, SimpleQueryMessage};
use syncforge_core::config::Endpoint;
use syncforge_core::{ErrorKind, Result};

/// A text row as returned by the simple-query protocol (every column is selected `::text`).
pub(crate) type TextRow = Vec<Option<String>>;

struct Portal {
    ident: String,
    expect: String,
}

pub(crate) struct Conn {
    ep: Endpoint,
    read_only: bool,
    label: &'static str,
    client: Option<Client>,
    portal: Option<Portal>,
}

impl Conn {
    pub fn new(ep: Endpoint, read_only: bool, label: &'static str) -> Conn {
        Conn {
            ep,
            read_only,
            label,
            client: None,
            portal: None,
        }
    }

    pub fn ctx(&self) -> String {
        format!("{} {}", self.label, self.ep.describe())
    }

    fn client(&mut self) -> Result<&mut Client> {
        if self.client.as_ref().is_none_or(|c| c.is_closed()) {
            self.portal = None;
            self.client = Some(connect(&self.ep, self.read_only)?);
        }
        Ok(self.client.as_mut().unwrap())
    }

    /// Runs `f` on the connection; a connection-class failure drops it so the next attempt reconnects.
    pub fn with<T>(&mut self, f: impl FnOnce(&mut Client, &str) -> Result<T>) -> Result<T> {
        let ctx = self.ctx();
        let r = f(self.client()?, &ctx);
        if matches!(&r, Err(e) if e.kind == ErrorKind::Connection) {
            self.client = None;
            self.portal = None;
        }
        r
    }

    /// Ends the portal's transaction, if any (read-only: rolling back equals committing).
    pub fn close_portal(&mut self) {
        if self.portal.take().is_some()
            && let Some(c) = self.client.as_mut()
            && !c.is_closed()
        {
            let _ = c.batch_execute("ROLLBACK");
        }
    }

    /// The next `limit` rows of `query` (no LIMIT clause), continuing the open portal when it was declared for
    /// `ident` and stopped exactly at `from`; otherwise the portal is declared anew. Record where the batch
    /// stopped with [`Conn::stopped_at`].
    pub fn fetch(&mut self, ident: &str, from: &str, query: &str, limit: usize) -> Result<Vec<TextRow>> {
        let reuse = self
            .portal
            .as_ref()
            .is_some_and(|p| p.ident == ident && p.expect == from);
        if !reuse {
            self.close_portal();
            let declare = format!(
                "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY; DECLARE sf_portal NO SCROLL CURSOR FOR {query}"
            );
            if let Err(e) = self.with(|c, ctx| c.batch_execute(&declare).map_err(|e| pg_error(e, ctx))) {
                self.rollback_quietly();
                return Err(e);
            }
            self.portal = Some(Portal {
                ident: ident.to_string(),
                expect: String::new(),
            });
        }
        let fetched = self.with(|c, ctx| {
            c.simple_query(&format!("FETCH FORWARD {limit} FROM sf_portal"))
                .map_err(|e| pg_error(e, ctx))
        });
        let rows: Vec<TextRow> = match fetched {
            Ok(msgs) => msgs
                .into_iter()
                .filter_map(|m| match m {
                    SimpleQueryMessage::Row(r) => Some((0..r.len()).map(|i| r.get(i).map(String::from)).collect()),
                    _ => None,
                })
                .collect(),
            Err(e) => {
                self.close_portal();
                return Err(e);
            }
        };
        if rows.len() < limit {
            self.close_portal();
        }
        Ok(rows)
    }

    fn rollback_quietly(&mut self) {
        self.portal = None;
        if let Some(c) = self.client.as_mut()
            && !c.is_closed()
        {
            let _ = c.batch_execute("ROLLBACK");
        }
    }

    pub fn stopped_at(&mut self, position: String) {
        if let Some(p) = self.portal.as_mut() {
            p.expect = position;
        }
    }
}
