use crate::{
    json, metadata,
    model::{Event, Filter},
};
use anyhow::{Result, ensure};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use rusqlite::{
    Connection, OpenFlags, OptionalExtension, params_from_iter, types::Value as SqlValue,
};
use serde::{Deserialize, Serialize};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};
pub const MAX_PAGE_SIZE: usize = 200;
pub const MAX_DETAIL_BYTES: i64 = 8 * 1048576;
pub struct Store {
    pub(crate) db: Connection,
    pub version: i64,
    identity: String,
    pub path: PathBuf,
}
const MIGRATIONS: [&str; 3] = [
    include_str!("schema/v1.sql"),
    include_str!("schema/v2.sql"),
    include_str!("schema/v3.sql"),
];
impl Store {
    pub fn open(path: &Path, write: bool) -> Result<Self> {
        let flags = if write {
            OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE
        } else {
            OpenFlags::SQLITE_OPEN_READ_ONLY
        };
        let db = Connection::open_with_flags(path, flags)?;
        db.busy_timeout(Duration::from_secs(10))?;
        db.execute_batch("PRAGMA foreign_keys=ON; PRAGMA temp_store=FILE;")?;
        let mut version: i64 = db.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        ensure!((0..=3).contains(&version), "unsupported index version");
        let tables: i64 = db.query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'",
            [],
            |r| r.get(0),
        )?;
        if tables == 0 {
            ensure!(write && version == 0, "empty index");
            db.execute_batch("BEGIN IMMEDIATE")?;
            let result = (|| -> Result<()> {
                db.execute_batch(include_str!("schema/legacy.sql"))?;
                for migration in MIGRATIONS {
                    db.execute_batch(migration)?;
                }
                db.execute_batch("COMMIT")?;
                Ok(())
            })();
            if result.is_err() {
                let _ = db.execute_batch("ROLLBACK");
            }
            result?;
            version = 3;
        }
        validate_schema(&db, version)?;
        let absolute = if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir()?.join(path)
        };
        // Go filepath.Abs cleans components without resolving a symlink.
        let mut clean = PathBuf::new();
        for c in absolute.components() {
            match c {
                std::path::Component::CurDir => {}
                std::path::Component::ParentDir => {
                    clean.pop();
                }
                _ => clean.push(c),
            }
        }
        Ok(Self {
            db,
            version,
            identity: json::path_hash(&clean),
            path: clean,
        })
    }
    pub fn require_current(&self) -> Result<()> {
        ensure!(
            self.version == 3,
            "index requires explicit migration to v3 and proven transaction metadata"
        );
        Ok(())
    }
    pub fn install_cancel(
        &self,
        cancel: std::sync::Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<()> {
        let start = std::time::Instant::now();
        self.db.progress_handler(
            1000,
            Some(move || {
                cancel.load(std::sync::atomic::Ordering::Relaxed)
                    || start.elapsed() > Duration::from_secs(20)
            }),
        )?;
        Ok(())
    }
    pub fn migrate(&mut self, backup: &Path) -> Result<()> {
        if self.version == 3 {
            return Ok(());
        }
        ensure!(!backup.exists(), "backup already exists");
        check_integrity(&self.db)?;
        self.db
            .execute("VACUUM INTO ?", [backup.to_string_lossy().as_ref()])?;
        self.db.execute_batch("BEGIN IMMEDIATE")?;
        let result = (|| -> Result<()> {
            for sql in &MIGRATIONS[self.version as usize..] {
                self.db.execute_batch(sql)?;
            }
            validate_schema(&self.db, 3)?;
            check_integrity(&self.db)?;
            self.db.execute_batch("COMMIT")?;
            Ok(())
        })();
        if result.is_err() {
            let _ = self.db.execute_batch("ROLLBACK");
        }
        result?;
        self.version = 3;
        Ok(())
    }
    fn select(&self, summary: bool) -> String {
        let payload = if summary {
            "'',''"
        } else {
            "COALESCE(e.before_json,''),COALESCE(e.after_json,'')"
        };
        let pk = if summary {
            "CASE WHEN length(e.pk_value)>2048 THEN substr(e.pk_value,1,2048)||' … (key label truncated)' ELSE COALESCE(e.pk_value,'') END"
        } else {
            "COALESCE(e.pk_value,'')"
        };
        let mut q = format!(
            "SELECT e.id,e.file,e.pos,e.timestamp,e.action,e.schema_name,e.table_name,{pk},{payload}"
        );
        q += if self.version >= 1 {
            ",COALESCE(e.file_id,0),COALESCE(b.source_id,''),COALESCE(b.file_prefix,''),COALESCE(b.file_sequence,0),COALESCE(e.event_start_pos,0),COALESCE(e.row_index,-1),e.row_encoding_version,e.metadata_status"
        } else {
            ",0,'','',0,0,-1,1,'legacy'"
        };
        q += if self.version >= 2 && !summary {
            ",COALESCE(e.schema_snapshot_id,0),COALESCE(e.table_id,0),COALESCE(e.before_key_json,''),COALESCE(e.after_key_json,''),COALESCE(m.origin,''),COALESCE(m.metadata_json,''),COALESCE(m.metadata_sha256,'')"
        } else {
            ",0,0,'','','','',''"
        };
        q += if self.version >= 3 {
            ",COALESCE(et.transaction_id,''),COALESCE(et.ordinal,-1)"
        } else {
            ",'',-1"
        };
        q += " FROM events e";
        if self.version >= 1 {
            q += " LEFT JOIN binlog_files b ON b.id=e.file_id";
        }
        if self.version >= 2 && !summary {
            q += " LEFT JOIN schema_snapshots m ON m.id=e.schema_snapshot_id AND m.source_id=b.source_id AND m.schema_name=e.schema_name AND m.table_name=e.table_name";
        }
        if self.version >= 3 {
            q += " LEFT JOIN event_transactions et ON et.event_id=e.id";
        }
        q
    }
    pub fn query(&self, filter: &Filter, limit: usize) -> Result<Vec<Event>> {
        let (clause, mut args) = filter_sql(filter, self.version)?;
        let mut q = self.select(false) + " WHERE 1=1" + &clause + " ORDER BY " + &self.order();
        if limit > 0 {
            q += " LIMIT ?";
            args.push((limit as i64).into());
        }
        self.read(&q, args, false)
    }
    pub fn bounded_query(
        &self,
        filter: &Filter,
        limit: usize,
        budget: usize,
    ) -> Result<Vec<Event>> {
        ensure!(limit > 0 && budget > 0, "invalid selection budget");
        let _tx = self.db.unchecked_transaction()?;
        let (clause, mut args) = filter_sql(filter, self.version)?;
        let mut from = " FROM events e".to_string();
        if self.version >= 1 {
            from += " LEFT JOIN binlog_files b ON b.id=e.file_id";
        }
        if self.version >= 2 {
            from += " LEFT JOIN schema_snapshots m ON m.id=e.schema_snapshot_id AND m.source_id=b.source_id AND m.schema_name=e.schema_name AND m.table_name=e.table_name";
        }
        let mut columns = vec![
            "e.before_json",
            "e.after_json",
            "e.pk_value",
            "e.schema_name",
            "e.table_name",
            "e.file",
        ];
        if self.version >= 1 {
            columns.push("b.source_id");
        }
        if self.version >= 2 {
            columns.extend(["e.before_key_json", "e.after_key_json", "m.metadata_json"]);
        }
        let bytes = |col: &str| format!("length(CAST(COALESCE({col},'') AS BLOB))");
        let estimate = columns
            .iter()
            .map(|c| bytes(c))
            .collect::<Vec<_>>()
            .join("+")
            + "+1024";
        let images = bytes("e.before_json") + "+" + &bytes("e.after_json");
        let meta = if self.version >= 2 {
            bytes("m.metadata_json")
        } else {
            "0".into()
        };
        let q = format!(
            "SELECT COUNT(*),COALESCE(SUM(bytes),0),COALESCE(MAX(images),0),COALESCE(MAX(meta),0) FROM(SELECT {estimate} AS bytes,{images} AS images,{meta} AS meta{from} WHERE 1=1{clause} LIMIT ?)"
        );
        args.push((limit as i64 + 1).into());
        let (count, total, images, meta): (i64, i64, i64, i64) =
            self.db.query_row(&q, params_from_iter(args), |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
            })?;
        ensure!(
            count <= limit as i64,
            "selection exceeds {limit} events; narrow filters"
        );
        ensure!(
            total <= budget as i64,
            "selection exceeds preview budget; narrow filters"
        );
        ensure!(
            images <= MAX_DETAIL_BYTES,
            "selected event exceeds preview limit (8 MiB)"
        );
        ensure!(meta <= 1048576, "snapshot exceeds 1 MiB");
        self.query(filter, limit)
    }
    fn order(&self) -> String {
        if self.version >= 1 {
            "COALESCE(b.source_id,''),COALESCE(b.file_prefix,''),COALESCE(b.file_sequence,0),COALESCE(e.event_start_pos,0),COALESCE(e.row_index,-1),e.timestamp,e.id".into()
        } else {
            "e.timestamp,e.pos,e.id".into()
        }
    }
    fn read(&self, q: &str, args: Vec<SqlValue>, summary: bool) -> Result<Vec<Event>> {
        let mut stmt = self.db.prepare(q)?;
        let mut rows = stmt.query(params_from_iter(args))?;
        let mut out = Vec::new();
        let mut snapshots = std::collections::BTreeMap::<
            i64,
            (String, String, std::sync::Arc<crate::model::Snapshot>),
        >::new();
        let mut cached_bytes = 0usize;
        while let Some(r) = rows.next()? {
            let mut e = Event {
                id: r.get(0)?,
                file: r.get(1)?,
                pos: r.get(2)?,
                timestamp: r.get(3)?,
                action: r.get(4)?,
                schema: r.get(5)?,
                table: r.get(6)?,
                pk: r.get(7)?,
                before: r.get(8)?,
                after: r.get(9)?,
                file_id: r.get(10)?,
                source: r.get(11)?,
                prefix: r.get(12)?,
                sequence: r.get(13)?,
                start: r.get(14)?,
                row_index: r.get(15)?,
                encoding: r.get(16)?,
                metadata_status: r.get(17)?,
                snapshot_id: r.get(18)?,
                table_id: u64::try_from(r.get::<_, i64>(19)?)
                    .map_err(|_| anyhow::anyhow!("invalid table ID"))?,
                before_key: r.get(20)?,
                after_key: r.get(21)?,
                origin: r.get(22)?,
                transaction_id: r.get(25)?,
                ordinal: r.get(26)?,
                ..Default::default()
            };
            chrono::DateTime::parse_from_rfc3339(&e.timestamp)
                .map_err(|_| anyhow::anyhow!("invalid event timestamp"))?;
            let raw: String = r.get(23)?;
            let hash: String = r.get(24)?;
            if e.snapshot_id > 0 {
                ensure!(
                    !raw.is_empty() && json::hash(&raw) == hash,
                    "snapshot missing or hash mismatch"
                );
                let s = if let Some((previous, previous_hash, snapshot)) =
                    snapshots.get(&e.snapshot_id)
                {
                    ensure!(
                        previous == &raw && previous_hash == &hash,
                        "snapshot changed within query"
                    );
                    snapshot.clone()
                } else {
                    let s = crate::model::Snapshot::decode(&raw)?;
                    ensure!(s.canonical()?.1 == hash, "snapshot canonical hash mismatch");
                    let s = std::sync::Arc::new(s);
                    if snapshots.len() < 128 && cached_bytes + raw.len() <= 1048576 {
                        cached_bytes += raw.len();
                        snapshots.insert(e.snapshot_id, (raw, hash, s.clone()));
                    }
                    s
                };
                e.snapshot = Some(s);
                metadata::validate_snapshot_event(&e)?;
            } else if !summary {
                metadata::validate_snapshot_event(&e)?;
            }
            out.push(e);
        }
        Ok(out)
    }
    pub fn detail(&self, id: i64, source: &str) -> Result<Event> {
        ensure!(id > 0, "event ID must be positive");
        let _tx = self.db.unchecked_transaction()?;
        let mut q="SELECT length(CAST(COALESCE(e.before_json,'') AS BLOB))+length(CAST(COALESCE(e.after_json,'') AS BLOB)) FROM events e".to_string();
        if self.version >= 1 {
            q += " LEFT JOIN binlog_files b ON b.id=e.file_id";
        }
        let f = Filter {
            source: source.into(),
            event_id: id,
            ..Default::default()
        };
        let (c, args) = filter_sql(&f, self.version)?;
        let size: i64 = self
            .db
            .query_row(&(q + " WHERE 1=1" + &c), params_from_iter(args), |r| {
                r.get(0)
            })
            .optional()?
            .ok_or_else(|| anyhow::anyhow!("event absent in selected source; refresh"))?;
        ensure!(
            size <= MAX_DETAIL_BYTES,
            "event exceeds detail limit (8 MiB)"
        );
        if self.version >= 2 {
            let meta:i64=self.db.query_row("SELECT COALESCE((SELECT length(CAST(metadata_json AS BLOB)) FROM schema_snapshots WHERE id=e.schema_snapshot_id),0) FROM events e WHERE e.id=?",[id],|r|r.get(0))?;
            ensure!(meta <= 1048576, "snapshot exceeds 1 MiB");
        }
        let events = self.query(&f, 1)?;
        events
            .into_iter()
            .next()
            .ok_or_else(|| anyhow::anyhow!("event disappeared; refresh"))
    }
    pub fn page(&self, f: &Filter, size: usize, cursor: &str) -> Result<Page> {
        let size = if size == 0 { 50 } else { size };
        ensure!(
            (1..=MAX_PAGE_SIZE).contains(&size),
            "page size must be 1–200"
        );
        let (clause, mut args) = filter_sql(f, self.version)?;
        let filter_hash = filter_hash(f)?;
        let mut c = if cursor.is_empty() {
            Cursor {
                version: 1,
                schema_version: self.version,
                index_identity: self.identity.clone(),
                filter_hash: filter_hash.clone(),
                high_water: 0,
                after: PagePosition::default(),
                start: true,
            }
        } else {
            ensure!(cursor.len() <= 8192, "invalid cursor");
            let raw = URL_SAFE_NO_PAD
                .decode(cursor)
                .map_err(|_| anyhow::anyhow!("invalid cursor"))?;
            let c: Cursor = json::strict(std::str::from_utf8(&raw)?)?;
            ensure!(
                c.version == 1
                    && c.schema_version == self.version
                    && c.index_identity == self.identity
                    && c.filter_hash == filter_hash
                    && c.high_water >= 0
                    && if c.start {
                        c.after == PagePosition::default()
                    } else {
                        c.after.id > 0 && c.after.id <= c.high_water
                    },
                "cursor does not match filter/index; refresh"
            );
            c
        };
        let _tx = self.db.unchecked_transaction()?;
        if cursor.is_empty() {
            c.high_water =
                self.db
                    .query_row("SELECT COALESCE(MAX(id),0) FROM events", [], |r| r.get(0))?;
        }
        let current = URL_SAFE_NO_PAD.encode(json::canonical(&c)?);
        let mut q = self.select(true) + " WHERE e.id<=?" + &clause;
        args.insert(0, c.high_water.into());
        if !c.start {
            let order = self.order();
            let after: Vec<SqlValue> = if self.version >= 1 {
                vec![
                    c.after.source.clone().into(),
                    c.after.prefix.clone().into(),
                    c.after.sequence.into(),
                    c.after.start.into(),
                    c.after.row.into(),
                    c.after.timestamp.clone().into(),
                    c.after.id.into(),
                ]
            } else {
                vec![
                    c.after.timestamp.clone().into(),
                    c.after.pos.into(),
                    c.after.id.into(),
                ]
            };
            q += &format!(" AND ({order})>({})", vec!["?"; after.len()].join(","));
            args.extend(after);
        }
        q += &format!(" ORDER BY {} LIMIT ?", self.order());
        args.push(((size + 1) as i64).into());
        let mut events = self.read(&q, args, true)?;
        let mut next = String::new();
        if events.len() > size {
            events.truncate(size);
            let e = events.last().unwrap();
            c.after = PagePosition {
                source: e.source.clone(),
                prefix: e.prefix.clone(),
                sequence: e.sequence,
                start: e.start,
                row: e.row_index,
                timestamp: e.timestamp.clone(),
                pos: e.pos,
                id: e.id,
            };
            c.start = false;
            next = URL_SAFE_NO_PAD.encode(json::canonical(&c)?);
        }
        Ok(Page {
            events,
            cursor: current,
            next_cursor: next,
            high_water: c.high_water,
        })
    }
    pub fn navigator(&self) -> Result<Vec<(String, String, String)>> {
        let q = if self.version >= 1 {
            "SELECT DISTINCT COALESCE(b.source_id,''),e.schema_name,e.table_name FROM events e LEFT JOIN binlog_files b ON b.id=e.file_id ORDER BY 1,2,3 LIMIT 10001"
        } else {
            "SELECT DISTINCT '',schema_name,table_name FROM events ORDER BY 1,2,3 LIMIT 10001"
        };
        let out = self
            .db
            .prepare(q)?
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        ensure!(
            out.len() <= 10000,
            "navigator exceeds 10000 tables; use filters"
        );
        Ok(out)
    }
}
fn check_integrity(db: &Connection) -> Result<()> {
    let values = db
        .prepare("PRAGMA integrity_check")?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    ensure!(
        values.iter().all(|s| s == "ok"),
        "SQLite integrity check failed"
    );
    let mut stmt = db.prepare("PRAGMA foreign_key_check")?;
    ensure!(
        stmt.query([])?.next()?.is_none(),
        "SQLite foreign key check failed"
    );
    Ok(())
}
fn validate_schema(db: &Connection, version: i64) -> Result<()> {
    let mut required = vec![
        (
            "events",
            vec![
                "id",
                "file",
                "pos",
                "timestamp",
                "action",
                "schema_name",
                "table_name",
                "before_json",
                "after_json",
                "pk_value",
            ],
        ),
        ("scanned_files", vec!["file", "scanned_at", "event_count"]),
    ];
    if version >= 1 {
        required[0].1.extend([
            "file_id",
            "event_start_pos",
            "row_index",
            "row_encoding_version",
            "metadata_status",
        ]);
        required.extend([
            ("binlog_sources", vec!["id", "label"]),
            (
                "binlog_files",
                vec![
                    "id",
                    "source_id",
                    "file_name",
                    "file_prefix",
                    "file_sequence",
                    "next_pos",
                    "prefix_sha256",
                    "header_sha256",
                    "observed_size",
                    "event_count",
                    "last_scanned_at",
                ],
            ),
        ]);
    }
    if version >= 2 {
        required[0].1.extend([
            "schema_snapshot_id",
            "table_id",
            "before_key_json",
            "after_key_json",
        ]);
        required.push((
            "schema_snapshots",
            vec![
                "id",
                "source_id",
                "schema_name",
                "table_name",
                "metadata_sha256",
                "origin",
                "metadata_json",
            ],
        ));
    }
    if version >= 3 {
        required.extend([
            (
                "source_transactions",
                vec![
                    "id",
                    "source_id",
                    "start_file_id",
                    "start_pos",
                    "end_file_id",
                    "end_pos",
                    "gtid",
                    "xid",
                    "status",
                    "begin_known",
                    "row_count",
                    "unsupported",
                    "started_at",
                    "ended_at",
                ],
            ),
            (
                "event_transactions",
                vec!["event_id", "transaction_id", "ordinal"],
            ),
            (
                "transaction_file_checkpoints",
                vec![
                    "file_id",
                    "next_pos",
                    "previous_file_id",
                    "previous_state_sha256",
                    "state_json",
                    "state_sha256",
                    "parser_version",
                ],
            ),
        ]);
    }
    for (minimum, tables) in [
        (1, vec!["binlog_sources", "binlog_files"]),
        (2, vec!["schema_snapshots"]),
        (
            3,
            vec![
                "source_transactions",
                "event_transactions",
                "transaction_file_checkpoints",
            ],
        ),
    ] {
        if version < minimum {
            for table in tables {
                let count: i64 = db.query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE name=?",
                    [table],
                    |r| r.get(0),
                )?;
                ensure!(
                    count == 0,
                    "index contains tables newer than declared schema version"
                );
            }
        }
    }
    for (table, cols) in required {
        let actual = db
            .prepare(&format!("PRAGMA table_info({table})"))?
            .query_map([], |r| {
                Ok((
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, i64>(5)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        ensure!(
            actual.len() == cols.len() && cols.iter().all(|c| actual.iter().any(|a| &a.0 == c)),
            "index schema missing required columns in {table}"
        );
        for (name, kind, pk) in actual {
            let expected = match name.as_str() {
                "id" if matches!(table, "binlog_sources" | "source_transactions") => "TEXT",
                "id"
                | "start_file_id"
                | "start_pos"
                | "end_file_id"
                | "end_pos"
                | "begin_known"
                | "row_count"
                | "event_id"
                | "ordinal"
                | "previous_file_id"
                | "parser_version"
                | "schema_snapshot_id"
                | "table_id"
                | "pos"
                | "event_count"
                | "file_id"
                | "event_start_pos"
                | "row_index"
                | "row_encoding_version"
                | "file_sequence"
                | "observed_size"
                | "next_pos" => "INTEGER",
                "timestamp" | "scanned_at" => "DATETIME",
                _ => "TEXT",
            };
            let expected_pk = if (name == "id" && table != "scanned_files")
                || (table == "event_transactions" && name == "event_id")
                || (table == "transaction_file_checkpoints" && name == "file_id")
                || (table == "scanned_files" && name == "file")
            {
                1
            } else {
                0
            };
            ensure!(
                kind.to_uppercase() == expected && pk == expected_pk,
                "invalid index column type/key in {table}"
            );
        }
    }
    if version >= 1 {
        let count:i64=db.query_row("SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name IN ('idx_events_source_position','idx_binlog_files_order')",[],|r|r.get(0))?;
        ensure!(count == 2, "required ordering indexes missing");
    }
    Ok(())
}
#[derive(Clone, Debug, Default)]
pub struct Page {
    pub events: Vec<Event>,
    pub cursor: String,
    pub next_cursor: String,
    pub high_water: i64,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct PagePosition {
    source: String,
    prefix: String,
    sequence: i64,
    start: i64,
    row: i64,
    timestamp: String,
    pos: i64,
    #[serde(rename = "ID")]
    id: i64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct Cursor {
    version: i64,
    schema_version: i64,
    index_identity: String,
    filter_hash: String,
    high_water: i64,
    after: PagePosition,
    start: bool,
}
pub fn parse_time(raw: &str) -> Result<String> {
    if raw.is_empty() {
        return Ok(String::new());
    }
    if let Ok(t) = chrono::DateTime::parse_from_rfc3339(raw) {
        return Ok(t
            .with_timezone(&chrono::Utc)
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true));
    }
    use chrono::TimeZone;
    let parsed = ["%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"]
        .iter()
        .find_map(|f| chrono::NaiveDateTime::parse_from_str(raw, f).ok())
        .or_else(|| {
            chrono::NaiveDate::parse_from_str(raw, "%Y-%m-%d")
                .ok()
                .and_then(|d| d.and_hms_opt(0, 0, 0))
        })
        .ok_or_else(|| anyhow::anyhow!("use timestamp YYYY-MM-DD HH:MM:SS"))?;
    let t = chrono::Local
        .from_local_datetime(&parsed)
        .single()
        .ok_or_else(|| anyhow::anyhow!("ambiguous local timestamp; use RFC3339"))?;
    Ok(t.with_timezone(&chrono::Utc)
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
}
fn filter_hash(f: &Filter) -> Result<String> {
    #[derive(Serialize)]
    #[allow(non_snake_case)]
    struct GoFilter<'a> {
        PK: &'a str,
        Key: &'a str,
        Schema: &'a str,
        Table: &'a str,
        Action: &'a str,
        SourceID: &'a str,
        EventID: i64,
        From: String,
        To: String,
        Limit: i64,
    }
    let zero = |s: &str| -> Result<String> {
        if s.is_empty() {
            Ok("0001-01-01T00:00:00Z".into())
        } else {
            parse_time(s)
        }
    };
    Ok(json::hash(json::canonical(&GoFilter {
        PK: &f.pk,
        Key: &f.key,
        Schema: &f.schema,
        Table: &f.table,
        Action: &f.action,
        SourceID: &f.source,
        EventID: f.event_id,
        From: zero(&f.from)?,
        To: zero(&f.to)?,
        Limit: 0,
    })?))
}
pub(crate) fn filter_sql(f: &Filter, version: i64) -> Result<(String, Vec<SqlValue>)> {
    ensure!(
        f.pk.is_empty() || f.key.is_empty(),
        "choose either --pk or --key"
    );
    ensure!(
        f.pk.len() <= 16384 && f.key.len() <= 16384,
        "key exceeds 16 KiB"
    );
    ensure!(f.event_id >= 0, "invalid event ID");
    ensure!(
        f.source.is_empty() || version >= 1,
        "source filter requires index v1"
    );
    let mut clause = String::new();
    let mut args = Vec::new();
    for (col, v) in [
        ("e.schema_name", &f.schema),
        ("e.table_name", &f.table),
        ("e.action", &f.action),
        ("b.source_id", &f.source),
    ] {
        if !v.is_empty() {
            clause += &format!(" AND {col}=?");
            args.push(v.clone().into());
        }
    }
    if f.event_id > 0 {
        clause += " AND e.id=?";
        args.push(f.event_id.into());
    }
    let from = parse_time(&f.from)?;
    let to = parse_time(&f.to)?;
    ensure!(
        from.is_empty() || to.is_empty() || from <= to,
        "from must not be after to"
    );
    for (col, t) in [
        ("unixepoch(e.timestamp)>=unixepoch(?)", from),
        ("unixepoch(e.timestamp)<=unixepoch(?)", to),
    ] {
        if !t.is_empty() {
            clause += &format!(" AND {col}");
            args.push(t.into());
        }
    }
    if f.pk.is_empty() && f.key.is_empty() {
        return Ok((clause, args));
    }
    ensure!(
        version >= 2,
        "key filter requires index v2 snapshot metadata"
    );
    let key = if !f.key.is_empty() {
        let row = crate::rowdata::decode(&f.key, 2)?;
        ensure!(
            row.values().all(|v| v.kind != "null"),
            "primary key cannot be NULL"
        );
        row
    } else {
        Default::default()
    };
    let mut parts = Vec::new();
    for col in ["e.before_key_json", "e.after_key_json"] {
        let safe = format!(
            "CASE WHEN json_valid({col}) THEN CASE WHEN json_type({col})='array' THEN {col} ELSE '[]' END ELSE '[]' END"
        );
        let mut part = format!("json_array_length({safe})=?");
        if !f.pk.is_empty() {
            args.extend([1.into(), f.pk.clone().into()]);
            part += &format!(" AND json_extract({safe},'$[0].value.value')=?");
        } else {
            args.push((key.len() as i64).into());
            for (name, v) in &key {
                part += &format!(
                    " AND EXISTS(SELECT 1 FROM json_each({safe}) k WHERE json_extract(CASE WHEN k.type='object' THEN k.value ELSE '{{}}' END,'$.column')=? AND json_extract(CASE WHEN k.type='object' THEN k.value ELSE '{{}}' END,'$.value.type')=? AND COALESCE(json_extract(CASE WHEN k.type='object' THEN k.value ELSE '{{}}' END,'$.value.value'),'')=? AND COALESCE(json_extract(CASE WHEN k.type='object' THEN k.value ELSE '{{}}' END,'$.value.charset'),'')=?)"
                );
                args.extend([
                    name.clone().into(),
                    v.kind.clone().into(),
                    v.value.clone().into(),
                    v.charset.clone().into(),
                ]);
            }
        }
        parts.push(format!("({part})"));
    }
    clause += &format!(
        " AND e.schema_snapshot_id IS NOT NULL AND ({})",
        parts.join(" OR ")
    );
    Ok((clause, args))
}
