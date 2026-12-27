//! Decoder for the pgoutput logical replication messages (protocol version 1, text tuples), as returned by
//! `pg_logical_slot_peek_binary_changes`. Reference: PostgreSQL docs, "Logical Replication Message Formats".

use syncforge_core::{Error, Result};

/// One column value in a tuple.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Datum {
    Null,
    /// A TOASTed value that the update did not change: pgoutput does not send it.
    Unchanged,
    Text(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RelColumn {
    pub name: String,
    pub key: bool,
    pub type_oid: u32,
    pub typmod: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Message {
    Begin {
        final_lsn: u64,
        /// Microseconds since 2000-01-01 (the PostgreSQL epoch).
        commit_ts: i64,
        xid: u32,
    },
    Commit {
        end_lsn: u64,
    },
    Relation {
        oid: u32,
        namespace: String,
        name: String,
        replica_identity: u8,
        columns: Vec<RelColumn>,
    },
    Insert {
        rel: u32,
        new: Vec<Datum>,
    },
    /// `old` is the old key ('K') or the whole old row ('O', replica identity full), when sent.
    Update {
        rel: u32,
        old: Option<Vec<Datum>>,
        new: Vec<Datum>,
    },
    Delete {
        rel: u32,
        old: Vec<Datum>,
    },
    Truncate {
        rels: Vec<u32>,
    },
    /// Origin, Type and logical decoding messages: not needed to apply row changes.
    Other(u8),
}

struct Reader<'a> {
    b: &'a [u8],
    at: usize,
}

impl<'a> Reader<'a> {
    fn bad(&self, what: &str) -> Error {
        Error::internal(format!("malformed pgoutput message: {what} at byte {}", self.at))
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self
            .at
            .checked_add(n)
            .filter(|&e| e <= self.b.len())
            .ok_or_else(|| self.bad("truncated"))?;
        let s = &self.b[self.at..end];
        self.at = end;
        Ok(s)
    }
    fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_be_bytes(self.take(2)?.try_into().unwrap()))
    }
    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn string(&mut self) -> Result<String> {
        let rest = &self.b[self.at..];
        let n = rest
            .iter()
            .position(|&c| c == 0)
            .ok_or_else(|| self.bad("unterminated string"))?;
        let s = String::from_utf8(rest[..n].to_vec()).map_err(|_| self.bad("non-UTF-8 string"))?;
        self.at += n + 1;
        Ok(s)
    }
    fn tuple(&mut self) -> Result<Vec<Datum>> {
        let n = self.u16()?;
        (0..n)
            .map(|_| match self.u8()? {
                b'n' => Ok(Datum::Null),
                b'u' => Ok(Datum::Unchanged),
                b't' => {
                    let len = self.u32()? as usize;
                    let bytes = self.take(len)?;
                    String::from_utf8(bytes.to_vec())
                        .map(Datum::Text)
                        .map_err(|_| self.bad("non-UTF-8 value"))
                }
                k => Err(self.bad(&format!("unsupported tuple value kind {:?}", k as char))),
            })
            .collect()
    }
}

pub(crate) fn decode(b: &[u8]) -> Result<Message> {
    let mut r = Reader { b, at: 0 };
    let tag = r.u8()?;
    let m = match tag {
        b'B' => {
            let final_lsn = r.u64()?;
            let commit_ts = r.u64()? as i64;
            Message::Begin {
                final_lsn,
                commit_ts,
                xid: r.u32()?,
            }
        }
        b'C' => {
            let _flags = r.u8()?;
            let _commit_lsn = r.u64()?;
            let end_lsn = r.u64()?;
            let _ts = r.u64()?;
            Message::Commit { end_lsn }
        }
        b'R' => {
            let oid = r.u32()?;
            let namespace = r.string()?;
            let name = r.string()?;
            let replica_identity = r.u8()?;
            let n = r.u16()?;
            let columns = (0..n)
                .map(|_| {
                    let flags = r.u8()?;
                    Ok(RelColumn {
                        name: r.string()?,
                        key: flags & 1 == 1,
                        type_oid: r.u32()?,
                        typmod: r.u32()? as i32,
                    })
                })
                .collect::<Result<_>>()?;
            Message::Relation {
                oid,
                namespace,
                name,
                replica_identity,
                columns,
            }
        }
        b'I' => {
            let rel = r.u32()?;
            if r.u8()? != b'N' {
                return Err(r.bad("insert without new tuple"));
            }
            Message::Insert { rel, new: r.tuple()? }
        }
        b'U' => {
            let rel = r.u32()?;
            let mut old = None;
            let mut kind = r.u8()?;
            if kind == b'K' || kind == b'O' {
                old = Some(r.tuple()?);
                kind = r.u8()?;
            }
            if kind != b'N' {
                return Err(r.bad("update without new tuple"));
            }
            Message::Update {
                rel,
                old,
                new: r.tuple()?,
            }
        }
        b'D' => {
            let rel = r.u32()?;
            match r.u8()? {
                b'K' | b'O' => Message::Delete { rel, old: r.tuple()? },
                _ => return Err(r.bad("delete without old tuple")),
            }
        }
        b'T' => {
            let n = r.u32()?;
            let _options = r.u8()?;
            Message::Truncate {
                rels: (0..n).map(|_| r.u32()).collect::<Result<_>>()?,
            }
        }
        other => return Ok(Message::Other(other)),
    };
    if r.at != b.len() {
        return Err(r.bad("trailing bytes"));
    }
    Ok(m)
}

/// `X/Y` (pg_lsn text form) as a number.
pub(crate) fn parse_lsn(s: &str) -> Result<u64> {
    let bad = || Error::internal(format!("malformed LSN {s:?}"));
    let (hi, lo) = s.split_once('/').ok_or_else(bad)?;
    let hi = u64::from_str_radix(hi, 16).map_err(|_| bad())?;
    let lo = u64::from_str_radix(lo, 16).map_err(|_| bad())?;
    if hi > u32::MAX as u64 || lo > u32::MAX as u64 {
        return Err(bad());
    }
    Ok(hi << 32 | lo)
}

pub(crate) fn format_lsn(lsn: u64) -> String {
    format!("{:X}/{:X}", lsn >> 32, lsn & 0xFFFF_FFFF)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tuple(vals: &[Option<&str>]) -> Vec<u8> {
        let mut b = (vals.len() as u16).to_be_bytes().to_vec();
        for v in vals {
            match v {
                None => b.push(b'n'),
                Some("<u>") => b.push(b'u'),
                Some(s) => {
                    b.push(b't');
                    b.extend((s.len() as u32).to_be_bytes());
                    b.extend(s.as_bytes());
                }
            }
        }
        b
    }

    #[test]
    fn decodes_every_row_message() {
        let mut rel = vec![b'R'];
        rel.extend(16384u32.to_be_bytes());
        rel.extend(b"public\0t\0");
        rel.push(b'd');
        rel.extend(2u16.to_be_bytes());
        rel.push(1);
        rel.extend(b"id\0");
        rel.extend(23u32.to_be_bytes());
        rel.extend((-1i32).to_be_bytes());
        rel.push(0);
        rel.extend(b"v\0");
        rel.extend(25u32.to_be_bytes());
        rel.extend((-1i32).to_be_bytes());
        let Message::Relation { name, columns, .. } = decode(&rel).unwrap() else {
            panic!()
        };
        assert_eq!(name, "t");
        assert!(columns[0].key && !columns[1].key);
        assert_eq!(columns[1].typmod, -1);

        let mut ins = vec![b'I'];
        ins.extend(16384u32.to_be_bytes());
        ins.push(b'N');
        ins.extend(tuple(&[Some("1"), Some("héllo")]));
        assert_eq!(
            decode(&ins).unwrap(),
            Message::Insert {
                rel: 16384,
                new: vec![Datum::Text("1".into()), Datum::Text("héllo".into())]
            }
        );

        let mut upd = vec![b'U'];
        upd.extend(16384u32.to_be_bytes());
        upd.push(b'K');
        upd.extend(tuple(&[Some("1"), None]));
        upd.push(b'N');
        upd.extend(tuple(&[Some("2"), Some("<u>")]));
        let Message::Update { old, new, .. } = decode(&upd).unwrap() else {
            panic!()
        };
        assert_eq!(old.unwrap()[0], Datum::Text("1".into()));
        assert_eq!(new[1], Datum::Unchanged);

        let mut del = vec![b'D'];
        del.extend(16384u32.to_be_bytes());
        del.push(b'K');
        del.extend(tuple(&[Some("2"), None]));
        assert!(matches!(decode(&del).unwrap(), Message::Delete { .. }));

        let mut commit = vec![b'C', 0];
        commit.extend(5u64.to_be_bytes());
        commit.extend(9u64.to_be_bytes());
        commit.extend(0u64.to_be_bytes());
        assert_eq!(decode(&commit).unwrap(), Message::Commit { end_lsn: 9 });
    }

    #[test]
    fn malformed_messages_are_errors_not_panics() {
        for bad in [&b""[..], b"I", b"I\0\0\0\x01X", b"R\0\0\0\x01public", b"C\0\0\0"] {
            assert!(decode(bad).is_err(), "{bad:?}");
        }
        let mut ins = vec![b'I'];
        ins.extend(1u32.to_be_bytes());
        ins.push(b'N');
        ins.extend(tuple(&[Some("1")]));
        ins.push(0);
        assert!(decode(&ins).is_err(), "trailing bytes");
    }

    #[test]
    fn lsn_round_trips() {
        assert_eq!(parse_lsn("16/B374D848").unwrap(), 0x16_B374_D848);
        assert_eq!(format_lsn(0x16_B374_D848), "16/B374D848");
        assert!(parse_lsn("zz").is_err() && parse_lsn("1/100000000").is_err());
    }
}
