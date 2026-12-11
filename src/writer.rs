//! Atomically publishes row/snapshot/transaction/checkpoint batches.
use crate::{
    json,
    metadata::{self, Position},
    model::Event,
    store::Store,
    transactions::{State, Tracker, Transaction},
};
use anyhow::{Result, ensure};
use rusqlite::{OptionalExtension, params};
use std::{cmp::Ordering, collections::BTreeMap};
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Checkpoint {
    pub file_id: i64,
    pub source: String,
    pub file: String,
    pub next: i64,
    pub observed: i64,
    pub prefix_hash: String,
    pub header_hash: String,
    pub count: i64,
}
pub struct ScanBatch<'a> {
    pub events: &'a [Event],
    pub state: &'a State,
    pub updated: &'a BTreeMap<String, Transaction>,
    pub next: i64,
    pub observed: i64,
    pub prefix_hash: &'a str,
    pub header_hash: &'a str,
}
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct TxCheckpoint {
    file_id: i64,
    next: i64,
    previous: i64,
    previous_hash: String,
    raw: String,
    hash: String,
}
pub struct FileWriter<'a> {
    store: &'a Store,
    pub checkpoint: Checkpoint,
    txcp: TxCheckpoint,
    previous: i64,
    previous_hash: String,
    clear: bool,
    closed: bool,
}
fn valid_hash(hash: &str) -> bool {
    hash.len() == 64
        && hash
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}
fn checkpoint(store: &Store, source: &str, file: &str) -> Result<Checkpoint> {
    Ok(store.db.query_row("SELECT id,COALESCE(next_pos,0),COALESCE(observed_size,0),COALESCE(prefix_sha256,''),COALESCE(header_sha256,''),event_count FROM binlog_files WHERE source_id=? AND file_name=?",params![source,file],|r|Ok(Checkpoint{file_id:r.get(0)?,next:r.get(1)?,observed:r.get(2)?,prefix_hash:r.get(3)?,header_hash:r.get(4)?,count:r.get(5)?,source:source.into(),file:file.into()})).optional()?.unwrap_or(Checkpoint{source:source.into(),file:file.into(),..Default::default()}))
}
fn tx_checkpoint(store: &Store, id: i64) -> Result<TxCheckpoint> {
    let row=store.db.query_row("SELECT file_id,next_pos,COALESCE(previous_file_id,0),COALESCE(previous_state_sha256,''),state_json,state_sha256,parser_version FROM transaction_file_checkpoints WHERE file_id=?",[id],|r|Ok((TxCheckpoint{file_id:r.get(0)?,next:r.get(1)?,previous:r.get(2)?,previous_hash:r.get(3)?,raw:r.get(4)?,hash:r.get(5)?},r.get::<_,i64>(6)?))).optional()?;
    let Some((c, v)) = row else {
        return Ok(TxCheckpoint::default());
    };
    ensure!(
        v == 1
            && valid_hash(&c.hash)
            && json::hash(&c.raw) == c.hash
            && if c.previous == 0 {
                c.previous_hash.is_empty()
            } else {
                valid_hash(&c.previous_hash)
            },
        "invalid transaction checkpoint hash/version"
    );
    let s = Tracker::restore(&c.raw)?.state;
    let (source, file): (String, String) = store.db.query_row(
        "SELECT source_id,file_name FROM binlog_files WHERE id=?",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    ensure!(
        s.source_id == source
            && s.next
                .as_ref()
                .map_or(c.next == 4, |p| p.file == file && p.pos == c.next),
        "transaction checkpoint differs from file/source"
    );
    Ok(c)
}
pub fn load_transaction(store: &Store, id: &str) -> Result<Transaction> {
    let mut t=store.db.query_row("SELECT t.id,t.source_id,b.file_name,t.start_pos,z.file_name,t.end_pos,COALESCE(t.gtid,''),COALESCE(t.xid,''),t.status,t.begin_known,t.row_count,COALESCE(t.unsupported,''),COALESCE(t.started_at,''),COALESCE(t.ended_at,'') FROM source_transactions t JOIN binlog_files b ON b.id=t.start_file_id AND b.source_id=t.source_id LEFT JOIN binlog_files z ON z.id=t.end_file_id AND z.source_id=t.source_id WHERE t.id=?",[id],|r|{
        let file:Option<String>=r.get(4)?;let pos:Option<i64>=r.get(5)?;if file.is_some()!=pos.is_some(){return Err(rusqlite::Error::InvalidQuery);}Ok(Transaction{id:r.get(0)?,source_id:r.get(1)?,start:Position{file:r.get(2)?,pos:r.get(3)?},end:file.zip(pos).map(|(file,pos)|Position{file,pos}),gtid:r.get(6)?,xid:r.get(7)?,status:r.get(8)?,begin_known:r.get(9)?,begin_seen:false,row_count:r.get(10)?,unsupported:r.get(11)?,started_at:r.get(12)?,ended_at:r.get(13)?})
    })?;
    if t.started_at.is_empty() {
        t.started_at = crate::transactions::ZERO_TIME.into();
    }
    if t.ended_at.is_empty() {
        t.ended_at = crate::transactions::ZERO_TIME.into();
    }
    t.validate()?;
    Ok(t)
}
impl<'a> FileWriter<'a> {
    pub fn begin(store: &'a Store, source: &str, file: &str, clear: bool) -> Result<Self> {
        store.require_current()?;
        ensure!(!source.trim().is_empty(), "source ID required");
        metadata::sequence(file)?;
        if clear {
            store.db.execute_batch("BEGIN IMMEDIATE")?;
        }
        let mut w = Self {
            store,
            checkpoint: Checkpoint::default(),
            txcp: TxCheckpoint::default(),
            previous: 0,
            previous_hash: String::new(),
            clear,
            closed: false,
        };
        w.checkpoint = checkpoint(store, source, file)?;
        if clear {
            w.ensure_file()?;
            let (p, s) = metadata::sequence(file)?;
            let id = w.checkpoint.file_id;
            let later:i64=store.db.query_row("SELECT COUNT(*) FROM binlog_files WHERE source_id=? AND file_prefix=? AND file_sequence>?",params![source,p,s],|r|r.get(0))?;
            let cross:i64=store.db.query_row("SELECT COUNT(*) FROM source_transactions t WHERE (t.start_file_id=? AND t.end_file_id IS NOT NULL AND t.end_file_id!=?) OR (t.start_file_id!=? AND (t.end_file_id=? OR EXISTS(SELECT 1 FROM event_transactions et JOIN events e ON e.id=et.event_id WHERE et.transaction_id=t.id AND e.file_id=?)))",params![id,id,id,id,id],|r|r.get(0))?;
            ensure!(
                later == 0 && cross == 0,
                "clear would invalidate cross-file transactions or later checkpoints; use a new index"
            );
            store
                .db
                .execute("DELETE FROM events WHERE file_id=?", [id])?;
            store.db.execute(
                "DELETE FROM transaction_file_checkpoints WHERE file_id=?",
                [id],
            )?;
            store.db.execute(
                "DELETE FROM source_transactions WHERE start_file_id=?",
                [id],
            )?;
            store.db.execute("UPDATE binlog_files SET next_pos=NULL,prefix_sha256=NULL,header_sha256=NULL,observed_size=NULL,event_count=0,last_scanned_at=NULL WHERE id=?",[id])?;
            w.checkpoint = checkpoint(store, source, file)?;
        } else {
            let c = &w.checkpoint;
            ensure!(
                c.file_id == 0 || c.next != 0,
                "file lacks resumable checkpoint; safely clear or use new index"
            );
            ensure!(
                c.next == 0
                    || (c.next >= 4
                        && c.observed >= c.next
                        && valid_hash(&c.prefix_hash)
                        && valid_hash(&c.header_hash)),
                "incomplete checkpoint metadata"
            );
        }
        Ok(w)
    }
    pub fn tracker(&mut self) -> Result<Tracker> {
        let c = tx_checkpoint(self.store, self.checkpoint.file_id)?;
        if self.checkpoint.next > 0 {
            ensure!(
                c.file_id > 0 && c.next == self.checkpoint.next,
                "file lacks proven transaction state"
            );
            self.txcp = c.clone();
            return Tracker::restore(&c.raw);
        }
        let (p, s) = metadata::sequence(&self.checkpoint.file)?;
        let db = &self.store.db;
        let different: i64 = db.query_row(
            "SELECT COUNT(*) FROM binlog_files WHERE source_id=? AND file_prefix!=?",
            params![self.checkpoint.source, p],
            |r| r.get(0),
        )?;
        ensure!(different == 0, "source contains incompatible streams");
        let prev:Option<(i64,Option<i64>,Option<i64>)>=db.query_row("SELECT id,next_pos,observed_size FROM binlog_files WHERE source_id=? AND file_prefix=? AND file_sequence<? ORDER BY file_sequence DESC LIMIT 1",params![self.checkpoint.source,p,s],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?;
        let Some((id, pos, size)) = prev else {
            return Tracker::new(&self.checkpoint.source);
        };
        let c = tx_checkpoint(self.store, id)?;
        ensure!(
            c.file_id > 0 && pos == Some(c.next) && pos == size && pos != Some(4),
            "preceding file is pending or lacks transaction state"
        );
        self.previous = id;
        self.previous_hash = c.hash.clone();
        let mut tracker = Tracker::restore(&c.raw)?;
        tracker.enter_file(&self.checkpoint.file)?;
        Ok(tracker)
    }
    fn ensure_file(&mut self) -> Result<()> {
        if self.checkpoint.file_id != 0 {
            return Ok(());
        }
        let (p, s) = metadata::sequence(&self.checkpoint.file)?;
        let db = &self.store.db;
        db.execute(
            "INSERT INTO binlog_sources(id,label) VALUES(?,?) ON CONFLICT(id) DO NOTHING",
            params![self.checkpoint.source, self.checkpoint.source],
        )?;
        db.execute("INSERT INTO binlog_files(source_id,file_name,file_prefix,file_sequence) VALUES(?,?,?,?)",params![self.checkpoint.source,self.checkpoint.file,p,s])?;
        self.checkpoint.file_id = db.last_insert_rowid();
        Ok(())
    }
    pub fn write(&mut self, batch: ScanBatch<'_>) -> Result<()> {
        let ScanBatch {
            events,
            state,
            updated,
            next,
            observed,
            prefix_hash,
            header_hash,
        } = batch;
        ensure!(!self.closed, "writer closed");
        let old = self.checkpoint.clone();
        let start = old.next.max(4);
        ensure!(
            next >= start
                && observed >= next
                && observed >= old.observed
                && valid_hash(prefix_hash)
                && valid_hash(header_hash)
                && (next != start || events.is_empty()),
            "invalid/regressing checkpoint"
        );
        ensure!(
            old.next == 0
                || next != old.next
                || (prefix_hash == old.prefix_hash && header_hash == old.header_hash),
            "hash changed without advancing checkpoint"
        );
        for e in events {
            ensure!(
                e.file == old.file && e.start >= start && e.start < next,
                "event outside batch"
            );
        }
        if !self.clear {
            self.store.db.execute_batch("BEGIN IMMEDIATE")?;
        }
        let result = (|| -> Result<()> {
            ensure!(
                checkpoint(self.store, &old.source, &old.file)? == old,
                "stale file checkpoint; retry"
            );
            self.ensure_file()?;
            insert_events(self.store, self.checkpoint.file_id, &old.source, events)?;
            self.write_transactions(events, state, updated, next)?;
            self.store.db.execute("UPDATE binlog_files SET next_pos=?,observed_size=?,prefix_sha256=?,header_sha256=?,event_count=?,last_scanned_at=? WHERE id=?",params![next,observed,prefix_hash,header_hash,old.count+events.len() as i64,chrono::Utc::now().to_rfc3339(),self.checkpoint.file_id])?;
            let raw = json::canonical(state)?;
            let c = TxCheckpoint {
                file_id: self.checkpoint.file_id,
                next,
                previous: if self.txcp.file_id > 0 {
                    self.txcp.previous
                } else {
                    self.previous
                },
                previous_hash: if self.txcp.file_id > 0 {
                    self.txcp.previous_hash.clone()
                } else {
                    self.previous_hash.clone()
                },
                hash: json::hash(&raw),
                raw,
            };
            if !self.clear {
                self.store.db.execute_batch("COMMIT")?;
            }
            self.txcp = c;
            self.checkpoint.next = next;
            self.checkpoint.observed = observed;
            self.checkpoint.prefix_hash = prefix_hash.into();
            self.checkpoint.header_hash = header_hash.into();
            self.checkpoint.count = old.count + events.len() as i64;
            Ok(())
        })();
        if result.is_err() {
            let _ = self.store.db.execute_batch("ROLLBACK");
            self.closed = self.clear;
            self.checkpoint = old;
        }
        result
    }
    fn write_transactions(
        &self,
        events: &[Event],
        state: &State,
        updated: &BTreeMap<String, Transaction>,
        next: i64,
    ) -> Result<()> {
        let db = &self.store.db;
        let c = &self.checkpoint;
        let current = tx_checkpoint(self.store, c.file_id)?;
        ensure!(current == self.txcp, "stale transaction checkpoint");
        let (p, s) = metadata::sequence(&c.file)?;
        let later:i64=db.query_row("SELECT COUNT(*) FROM binlog_files WHERE source_id=? AND file_prefix=? AND file_sequence>?",params![c.source,p,s],|r|r.get(0))?;
        ensure!(
            later == 0 || (current.file_id > 0 && next == current.next),
            "earlier file cannot advance after later files"
        );
        let (prev, hash) = if current.file_id > 0 {
            (current.previous, current.previous_hash.clone())
        } else {
            (self.previous, self.previous_hash.clone())
        };
        if prev > 0 {
            ensure!(
                tx_checkpoint(self.store, prev)?.hash == hash,
                "preceding state changed"
            );
        } else {
            let n:i64=db.query_row("SELECT COUNT(*) FROM binlog_files WHERE source_id=? AND file_prefix=? AND file_sequence<?",params![c.source,p,s],|r|r.get(0))?;
            ensure!(n == 0, "preceding file appeared during scan");
        }
        let raw = json::canonical(state)?;
        Tracker::restore(&raw)?;
        ensure!(
            state.source_id == c.source
                && state
                    .next
                    .as_ref()
                    .map_or(next == 4, |p| p.file == c.file && p.pos == next),
            "state outside checkpoint"
        );
        for t in updated.values() {
            t.validate()?;
            ensure!(t.source_id == c.source, "transaction source differs");
            let start_id: i64 = db.query_row(
                "SELECT id FROM binlog_files WHERE source_id=? AND file_name=?",
                params![t.source_id, t.start.file],
                |r| r.get(0),
            )?;
            let end = if let Some(p) = &t.end {
                Some((
                    db.query_row::<i64, _, _>(
                        "SELECT id FROM binlog_files WHERE source_id=? AND file_name=?",
                        params![t.source_id, p.file],
                        |r| r.get(0),
                    )?,
                    p.pos,
                ))
            } else {
                None
            };
            let old: Option<(String, i64, Option<i64>)> = db
                .query_row(
                    "SELECT status,row_count,end_pos FROM source_transactions WHERE id=?",
                    [&t.id],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?;
            if let Some((status, count, end)) = old {
                ensure!(
                    end.is_none()
                        && t.row_count >= count
                        && matches!(status.as_str(), "open" | "unknown"),
                    "closed/regressing source transaction"
                );
            }
            db.execute("INSERT INTO source_transactions(id,source_id,start_file_id,start_pos,end_file_id,end_pos,gtid,xid,status,begin_known,row_count,unsupported,started_at,ended_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET end_file_id=excluded.end_file_id,end_pos=excluded.end_pos,xid=excluded.xid,status=excluded.status,begin_known=excluded.begin_known,row_count=excluded.row_count,unsupported=excluded.unsupported,ended_at=excluded.ended_at",params![t.id,t.source_id,start_id,t.start.pos,end.map(|x|x.0),end.map(|x|x.1),nullable(&t.gtid),nullable(&t.xid),t.status,t.begin_known,t.row_count,nullable(&t.unsupported),t.started_at,t.ended_at])?;
        }
        if let Some(a) = &state.active {
            let stored = load_transaction(self.store, &a.id)?;
            ensure!(
                stored.end.is_none()
                    && stored.row_count == a.row_count
                    && stored.status == a.status
                    && stored.gtid == a.gtid
                    && stored.unsupported == a.unsupported
                    && stored.start == a.start
                    && stored.source_id == a.source_id,
                "active state differs from persisted transaction"
            );
        }
        let prior = if !current.raw.is_empty() {
            current.raw.clone()
        } else if prev > 0 {
            tx_checkpoint(self.store, prev)?.raw
        } else {
            String::new()
        };
        if !prior.is_empty() {
            if let Some(old) = Tracker::restore(&prior)?.state.active {
                if state.active.as_ref().map(|a| &a.id) != Some(&old.id) {
                    ensure!(
                        load_transaction(self.store, &old.id)?.end.is_some(),
                        "closed source state not persisted"
                    );
                }
            }
        }
        let mut stmt=db.prepare("INSERT INTO event_transactions(event_id,transaction_id,ordinal) SELECT id,?,? FROM events WHERE file_id=? AND event_start_pos=? AND row_index=?")?;
        let mut memberships = BTreeMap::new();
        for e in events {
            ensure!(
                !e.transaction_id.is_empty() && e.ordinal >= 0,
                "row lacks transaction assignment"
            );
            if !memberships.contains_key(&e.transaction_id) {
                let t = load_transaction(self.store, &e.transaction_id)?;
                if memberships.len() >= 128 {
                    memberships.clear();
                }
                memberships.insert(e.transaction_id.clone(), t);
            }
            let t = &memberships[&e.transaction_id];
            let p = Position {
                file: e.file.clone(),
                pos: e.start,
            };
            ensure!(
                metadata::compare(&t.start, &p)? != Ordering::Greater
                    && t.source_id == c.source
                    && e.ordinal < t.row_count,
                "invalid row assignment"
            );
            if let Some(end) = &t.end {
                ensure!(
                    metadata::compare(&p, end)? == Ordering::Less,
                    "row beyond transaction end"
                );
            }
            ensure!(
                stmt.execute(params![
                    e.transaction_id,
                    e.ordinal,
                    c.file_id,
                    e.start,
                    e.row_index
                ])? == 1,
                "membership row missing"
            );
        }
        db.execute("INSERT INTO transaction_file_checkpoints(file_id,next_pos,previous_file_id,previous_state_sha256,state_json,state_sha256,parser_version) VALUES(?,?,?,?,?,?,1) ON CONFLICT(file_id) DO UPDATE SET next_pos=excluded.next_pos,state_json=excluded.state_json,state_sha256=excluded.state_sha256",params![c.file_id,next,if prev==0{None}else{Some(prev)},nullable(&hash),raw,json::hash(&raw)])?;
        Ok(())
    }
    pub fn finish(&mut self) -> Result<()> {
        ensure!(
            !self.closed && self.checkpoint.next >= 4,
            "cannot finish without checkpoint"
        );
        if self.clear {
            self.store.db.execute_batch("COMMIT")?;
        }
        self.closed = true;
        Ok(())
    }
}
impl Drop for FileWriter<'_> {
    fn drop(&mut self) {
        if self.clear && !self.closed {
            let _ = self.store.db.execute_batch("ROLLBACK");
        }
    }
}
fn nullable(s: &str) -> Option<&str> {
    if s.is_empty() { None } else { Some(s) }
}
fn insert_events(store: &Store, file_id: i64, source: &str, events: &[Event]) -> Result<()> {
    let mut cache = BTreeMap::new();
    let mut bytes = 0usize;
    let mut stmt=store.db.prepare("INSERT INTO events(file,pos,timestamp,action,schema_name,table_name,before_json,after_json,pk_value,file_id,event_start_pos,row_index,row_encoding_version,metadata_status,schema_snapshot_id,table_id,before_key_json,after_key_json) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)")?;
    for e in events {
        metadata::validate_snapshot_event(e)?;
        ensure!(
            e.start >= 4
                && e.row_index >= 0
                && matches!(e.encoding, 1 | 2)
                && matches!(e.metadata_status.as_str(), "ordered" | "verified"),
            "missing row ordering/encoding metadata"
        );
        let mut snapshot_id = None;
        if let Some(s) = &e.snapshot {
            ensure!(
                matches!(e.origin.as_str(), "live" | "binlog" | "provided"),
                "invalid snapshot origin"
            );
            let (raw, hash) = s.canonical()?;
            let key = (
                e.schema.clone(),
                e.table.clone(),
                e.origin.clone(),
                hash.clone(),
            );
            let id = if let Some(id) = cache.get(&key) {
                *id
            } else {
                store.db.execute("INSERT INTO schema_snapshots(source_id,schema_name,table_name,metadata_sha256,origin,metadata_json) VALUES(?,?,?,?,?,?) ON CONFLICT DO NOTHING",params![source,e.schema,e.table,hash,e.origin,raw])?;
                let(id,persisted):(i64,String)=store.db.query_row("SELECT id,metadata_json FROM schema_snapshots WHERE source_id=? AND schema_name=? AND table_name=? AND metadata_sha256=? AND origin=?",params![source,e.schema,e.table,hash,e.origin],|r|Ok((r.get(0)?,r.get(1)?)))?;
                ensure!(persisted == raw, "persisted snapshot changed");
                let size =
                    source.len() + e.schema.len() + e.table.len() + e.origin.len() + raw.len();
                if cache.len() < 128 && size <= 1048576 - bytes {
                    bytes += size;
                    cache.insert(key, id);
                }
                id
            };
            ensure!(
                e.snapshot_id == 0 || e.snapshot_id == id,
                "snapshot identity/content conflict"
            );
            snapshot_id = Some(id);
        } else {
            ensure!(
                e.metadata_status != "verified"
                    && e.before_key.is_empty()
                    && e.after_key.is_empty(),
                "snapshot metadata missing"
            );
        }
        if e.encoding == 2 {
            let b = if matches!(e.action.as_str(), "UPDATE" | "DELETE") {
                Some(crate::rowdata::decode(&e.before, 2)?)
            } else {
                None
            };
            let a = if matches!(e.action.as_str(), "UPDATE" | "INSERT") {
                Some(crate::rowdata::decode(&e.after, 2)?)
            } else {
                None
            };
            ensure!(
                matches!(e.action.as_str(), "INSERT" | "UPDATE" | "DELETE"),
                "unknown action"
            );
            if e.action == "UPDATE" {
                ensure!(
                    b.unwrap().keys().eq(a.unwrap().keys()),
                    "incomplete UPDATE image"
                );
            }
        }
        stmt.execute(params![
            e.file,
            e.pos,
            e.timestamp,
            e.action,
            e.schema,
            e.table,
            e.before,
            e.after,
            e.pk,
            file_id,
            e.start,
            e.row_index,
            e.encoding,
            e.metadata_status,
            snapshot_id,
            if e.snapshot.is_some() {
                Some(e.table_id as i64)
            } else {
                None
            },
            nullable(&e.before_key),
            nullable(&e.after_key)
        ])?;
    }
    Ok(())
}
