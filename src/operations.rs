use crate::{
    json,
    metadata::{self, Position},
    model::{Event, Mapping},
    sqlgen,
    store::Store,
    transactions::Transaction,
    writer,
};
use anyhow::{Result, ensure};
use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
    io::Write,
};
#[derive(Clone, Debug, Default)]
pub struct Options {
    pub reverse: bool,
    pub allow_partial: bool,
    pub continue_on_error: bool,
    pub mapping: Mapping,
}
#[derive(Clone, Debug)]
pub struct Group {
    pub transaction: Transaction,
    pub indexes: Vec<usize>,
    pub partial: bool,
}
#[derive(Clone, Debug)]
pub struct Plan {
    pub events: Vec<Event>,
    pub groups: Vec<Group>,
    pub options: Options,
}
impl Plan {
    pub fn prepare(store: &Store, events: Vec<Event>, options: Options) -> Result<Self> {
        store.require_current()?;
        let _tx = store.db.unchecked_transaction()?;
        let mut groups = Vec::<Group>::new();
        let mut by_id = BTreeMap::new();
        let mut seen = BTreeSet::new();
        let mut source = None;
        for (i, e) in events.iter().enumerate() {
            ensure!(
                !e.transaction_id.is_empty(),
                "event lacks source transaction boundaries; rescan into new index"
            );
            ensure!(seen.insert(e.id), "duplicate event selection");
            if let Some(s) = source {
                ensure!(s == &e.source, "select one source");
            } else {
                source = Some(&e.source);
            }
            let(id,ordinal,sid,file,start,row):(String,i64,String,String,i64,i64)=store.db.query_row("SELECT et.transaction_id,et.ordinal,b.source_id,b.file_name,e.event_start_pos,e.row_index FROM event_transactions et JOIN events e ON e.id=et.event_id JOIN binlog_files b ON b.id=e.file_id WHERE et.event_id=?",[e.id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?)))?;
            ensure!(
                id == e.transaction_id
                    && ordinal == e.ordinal
                    && sid == e.source
                    && file == e.file
                    && start == e.start
                    && row == e.row_index,
                "selected event membership changed; preview again"
            );
            let j = if let Some(j) = by_id.get(&id) {
                *j
            } else {
                let t = writer::load_transaction(store, &id)?;
                ensure!(
                    t.status == "committed" && t.begin_known && t.unsupported.is_empty(),
                    "transaction must be complete committed and supported"
                );
                let(n,min,max):(i64,i64,i64)=store.db.query_row("SELECT COUNT(*),COALESCE(MIN(ordinal),-1),COALESCE(MAX(ordinal),-1) FROM event_transactions WHERE transaction_id=?",[&id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?;
                ensure!(
                    n == t.row_count && min == 0 && max == n - 1,
                    "transaction membership incomplete"
                );
                let j = groups.len();
                groups.push(Group {
                    transaction: t,
                    indexes: Vec::new(),
                    partial: false,
                });
                by_id.insert(id, j);
                j
            };
            let t = &groups[j].transaction;
            let p = Position {
                file: e.file.clone(),
                pos: e.start,
            };
            ensure!(
                metadata::compare(&t.start, &p)? != Ordering::Greater
                    && metadata::compare(&p, t.end.as_ref().unwrap())? == Ordering::Less
                    && e.source == t.source_id
                    && e.ordinal >= 0
                    && e.ordinal < t.row_count,
                "event outside transaction"
            );
            groups[j].indexes.push(i);
        }
        for g in &mut groups {
            g.indexes.sort_by_key(|i| events[*i].ordinal);
            g.partial = g.indexes.len() as i64 != g.transaction.row_count;
            ensure!(
                !g.partial || options.allow_partial,
                "filter cuts transaction; explicitly allow partial transactions"
            );
        }
        groups.sort_by(|a, b| {
            metadata::compare(&a.transaction.start, &b.transaction.start).unwrap_or(Ordering::Equal)
        });
        let plan = Self {
            events,
            groups,
            options,
        };
        plan.validate()?;
        for e in &plan.events {
            sqlgen::generate(e, &plan.options.mapping, plan.options.reverse, true)?;
        }
        Ok(plan)
    }
    pub fn validate(&self) -> Result<()> {
        for (i, g) in self.groups.iter().enumerate() {
            let t = &g.transaction;
            t.validate()?;
            ensure!(
                t.status == "committed"
                    && t.begin_known
                    && t.unsupported.is_empty()
                    && !g.indexes.is_empty()
                    && g.indexes.len() as i64 <= t.row_count,
                "invalid source group"
            );
            let partial = g.indexes.len() as i64 != t.row_count;
            ensure!(
                partial == g.partial && (!partial || self.options.allow_partial),
                "partial choice required"
            );
            if i > 0 {
                let prev = &self.groups[i - 1].transaction;
                ensure!(
                    prev.source_id == t.source_id
                        && metadata::compare(&prev.start, &t.start)? == Ordering::Less,
                    "source groups must be unique and ordered"
                );
            }
            let mut previous = -1;
            for (j, index) in g.indexes.iter().enumerate() {
                let e = self
                    .events
                    .get(*index)
                    .ok_or_else(|| anyhow::anyhow!("invalid group index"))?;
                let p = Position {
                    file: e.file.clone(),
                    pos: e.start,
                };
                ensure!(
                    e.id > 0
                        && e.source == t.source_id
                        && e.transaction_id == t.id
                        && e.ordinal > previous
                        && e.ordinal < t.row_count
                        && metadata::compare(&t.start, &p)? != Ordering::Greater
                        && metadata::compare(&p, t.end.as_ref().unwrap())? == Ordering::Less
                        && (partial || e.ordinal == j as i64),
                    "invalid event identity/ordinal/boundary"
                );
                previous = e.ordinal;
            }
        }
        Ok(())
    }
    pub fn ordered_groups(&self) -> Vec<&Group> {
        let mut groups: Vec<_> = self.groups.iter().collect();
        if self.options.reverse {
            groups.reverse();
        }
        groups
    }
    pub fn ordered_events<'a>(&'a self, g: &Group) -> Vec<&'a Event> {
        let mut events: Vec<_> = g.indexes.iter().map(|i| &self.events[*i]).collect();
        if self.options.reverse {
            events.reverse();
        }
        events
    }
    pub fn write_sql(&self, mut w: impl Write) -> Result<()> {
        self.validate()?;
        for e in &self.events {
            sqlgen::generate(e, &self.options.mapping, self.options.reverse, true)?;
        }
        w.write_all(include_str!("sql/export-header.sql").as_bytes())?;
        for g in self.ordered_groups() {
            writeln!(
                w,
                "-- transaction:{} source:{} selected:{}/{} partial:{}\nSTART TRANSACTION;",
                g.transaction.id,
                safe_comment(&g.transaction.source_id),
                g.indexes.len(),
                g.transaction.row_count,
                g.partial
            )?;
            for e in self.ordered_events(g) {
                let target = self
                    .options
                    .mapping
                    .get(&e.schema)
                    .filter(|s| !s.is_empty())
                    .unwrap_or(&e.schema);
                writeln!(
                    w,
                    "-- event:{} ordinal:{} source:{}.{} target:{}.{}\n{};",
                    e.id,
                    e.ordinal,
                    safe_comment(&e.schema),
                    safe_comment(&e.table),
                    safe_comment(target),
                    safe_comment(&e.table),
                    sqlgen::generate(e, &self.options.mapping, self.options.reverse, true)?
                )?;
            }
            w.write_all(b"COMMIT;\n\n")?;
        }
        w.write_all(include_str!("sql/export-footer.sql").as_bytes())?;
        Ok(())
    }
    pub fn revalidate(&self, store: &Store) -> Result<()> {
        // Ensure the immutable preview still matches the persisted source rows.
        for e in &self.events {
            let current = store.detail(e.id, &e.source)?;
            ensure!(
                json::canonical(&current)? == json::canonical(e)?,
                "selected source changed; preview again"
            );
        }
        Self::prepare(store, self.events.clone(), self.options.clone())?;
        Ok(())
    }
}
pub fn safe_comment(s: &str) -> String {
    s.chars()
        .map(|c| if c < ' ' || c == '\u{7f}' { ' ' } else { c })
        .collect()
}
