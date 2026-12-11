use crate::{
    json,
    metadata::{Position, compare, sequence},
};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
pub const ZERO_TIME: &str = "0001-01-01T00:00:00Z";
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Transaction {
    pub id: String,
    pub source_id: String,
    pub start: Position,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<Position>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub gtid: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub xid: String,
    pub status: String,
    pub begin_known: bool,
    pub begin_seen: bool,
    pub row_count: i64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub unsupported: String,
    pub started_at: String,
    pub ended_at: String,
}
pub fn identity(source: &str, p: &Position) -> Result<String> {
    Ok(json::hash(json::canonical(&(source, &p.file, p.pos))?))
}
impl Transaction {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.source_id.is_empty()
                && self.id == identity(&self.source_id, &self.start)?
                && self.row_count >= 0,
            "invalid transaction identity/count"
        );
        compare(&self.start, &self.start)?;
        if let Some(end) = &self.end {
            ensure!(
                compare(&self.start, end)? == Ordering::Less,
                "invalid transaction end"
            );
        }
        ensure!(
            match self.status.as_str() {
                "open" => self.begin_known && self.end.is_none(),
                "committed" => self.begin_known && self.end.is_some(),
                "rolled_back" | "incomplete" => self.end.is_some(),
                "unknown" => !self.begin_known,
                _ => false,
            },
            "invalid transaction status/boundaries"
        );
        ensure!(
            matches!(
                self.unsupported.as_str(),
                "" | "ddl" | "statement" | "xa" | "compressed"
            ),
            "invalid unsupported category"
        );
        chrono::DateTime::parse_from_rfc3339(&self.started_at)?;
        chrono::DateTime::parse_from_rfc3339(&self.ended_at)?;
        Ok(())
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct State {
    pub version: i64,
    pub source_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<Position>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active: Option<Transaction>,
}
#[derive(Clone, Debug)]
pub struct Tracker {
    pub state: State,
}
#[derive(Clone, Debug)]
pub enum Marker {
    Other,
    Rows,
    Query(String, u16),
    Gtid(String),
    Xid(String),
    Unsupported(&'static str),
}
#[derive(Clone, Debug, Default)]
pub struct Observation {
    pub assignment: Option<(String, i64)>,
    pub closed: Vec<Transaction>,
}
impl Tracker {
    pub fn new(source: &str) -> Result<Self> {
        ensure!(!source.is_empty(), "source ID required");
        Ok(Self {
            state: State {
                version: 1,
                source_id: source.into(),
                next: None,
                active: None,
            },
        })
    }
    pub fn restore(raw: &str) -> Result<Self> {
        ensure!(raw.len() <= 16384, "transaction checkpoint exceeds 16 KiB");
        let s: State = json::strict(raw)?;
        ensure!(
            s.version == 1 && !s.source_id.is_empty(),
            "unsupported transaction checkpoint"
        );
        if let Some(next) = &s.next {
            compare(next, next)?;
        }
        if let Some(active) = &s.active {
            active.validate()?;
            ensure!(
                active.source_id == s.source_id
                    && active.end.is_none()
                    && matches!(active.status.as_str(), "open" | "unknown")
                    && s.next.is_some(),
                "invalid active checkpoint"
            );
            ensure!(
                compare(&active.start, s.next.as_ref().unwrap())? == Ordering::Less,
                "active transaction beyond checkpoint"
            );
        }
        Ok(Self { state: s })
    }
    fn check_position(&self, p: &Position) -> Result<()> {
        compare(p, p)?;
        if let Some(prev) = &self.state.next {
            ensure!(
                compare(prev, p)? != Ordering::Greater,
                "transaction stream moved backwards"
            );
            let (_, a) = sequence(&prev.file)?;
            let (_, b) = sequence(&p.file)?;
            ensure!(
                prev.file == p.file || (a != b && (self.state.active.is_none() || b - a == 1)),
                "missing/replaced file in transaction continuation"
            );
        }
        Ok(())
    }
    pub fn enter_file(&mut self, file: &str) -> Result<()> {
        let p = Position {
            file: file.into(),
            pos: 4,
        };
        self.check_position(&p)?;
        self.state.next = Some(p);
        Ok(())
    }
    pub fn feed(
        &mut self,
        p: Position,
        size: i64,
        timestamp: &str,
        marker: Marker,
        rows: i64,
    ) -> Result<Observation> {
        ensure!(
            size >= 19 && rows >= 0 && matches!(marker, Marker::Rows) == (rows > 0),
            "invalid transaction event/count"
        );
        self.check_position(&p)?;
        let end = Position {
            file: p.file.clone(),
            pos: p
                .pos
                .checked_add(size)
                .ok_or_else(|| anyhow::anyhow!("position overflow"))?,
        };
        let mut work = self.clone();
        let mut out = Observation::default();
        match marker {
            Marker::Gtid(gtid) => {
                work.close("incomplete", "", &p, timestamp, &mut out);
                work.start(true, gtid, &p, timestamp)?;
            }
            Marker::Query(query, code) => {
                if code != 0 {
                    work.unsupported("statement", &p, timestamp)?;
                } else {
                    let query = query.trim().trim_end_matches(';').trim().to_uppercase();
                    match query.as_str() {
                        "BEGIN" | "BEGIN WORK" | "START TRANSACTION" => {
                            let merge = work.state.active.as_ref().is_some_and(|a| {
                                a.begin_known && !a.begin_seen && a.row_count == 0
                            });
                            if !merge {
                                work.close("incomplete", "", &p, timestamp, &mut out);
                                work.start(true, String::new(), &p, timestamp)?;
                            }
                            work.state.active.as_mut().unwrap().begin_seen = true;
                        }
                        "COMMIT" | "COMMIT WORK" => {
                            work.close("committed", "", &end, timestamp, &mut out)
                        }
                        "ROLLBACK" | "ROLLBACK WORK" => {
                            work.close("rolled_back", "", &end, timestamp, &mut out)
                        }
                        _ => {
                            let first = query.split_whitespace().next().unwrap_or("");
                            let category = match first {
                                "ALTER" | "CREATE" | "DROP" | "TRUNCATE" | "RENAME" | "GRANT"
                                | "REVOKE" | "ANALYZE" | "OPTIMIZE" | "REPAIR" => "ddl",
                                "XA" => "xa",
                                _ => "statement",
                            };
                            work.unsupported(category, &p, timestamp)?;
                        }
                    }
                }
            }
            Marker::Xid(xid) => work.close("committed", &xid, &end, timestamp, &mut out),
            Marker::Rows => {
                if work.state.active.is_none() {
                    work.start(false, String::new(), &p, timestamp)?;
                }
                let a = work.state.active.as_mut().unwrap();
                out.assignment = Some((a.id.clone(), a.row_count));
                a.row_count = a
                    .row_count
                    .checked_add(rows)
                    .ok_or_else(|| anyhow::anyhow!("row count overflow"))?;
            }
            Marker::Unsupported(category) => work.unsupported(category, &p, timestamp)?,
            Marker::Other => {}
        }
        work.state.next = Some(end);
        self.state = work.state;
        Ok(out)
    }
    fn start(&mut self, known: bool, gtid: String, p: &Position, time: &str) -> Result<()> {
        self.state.active = Some(Transaction {
            id: identity(&self.state.source_id, p)?,
            source_id: self.state.source_id.clone(),
            start: p.clone(),
            end: None,
            gtid,
            xid: String::new(),
            status: if known { "open" } else { "unknown" }.into(),
            begin_known: known,
            begin_seen: false,
            row_count: 0,
            unsupported: String::new(),
            started_at: time.into(),
            ended_at: ZERO_TIME.into(),
        });
        Ok(())
    }
    fn close(
        &mut self,
        status: &str,
        xid: &str,
        end: &Position,
        time: &str,
        out: &mut Observation,
    ) {
        if let Some(mut a) = self.state.active.take() {
            a.status = if status == "committed" && !a.begin_known {
                "unknown"
            } else {
                status
            }
            .into();
            a.end = Some(end.clone());
            a.xid = xid.into();
            a.ended_at = time.into();
            out.closed.push(a);
        }
    }
    fn unsupported(&mut self, category: &str, p: &Position, time: &str) -> Result<()> {
        if self.state.active.is_none() {
            self.start(false, String::new(), p, time)?;
        }
        self.state.active.as_mut().unwrap().unsupported = category.into();
        Ok(())
    }
}
