use crate::{
    json,
    metadata::{self, History, Position},
    model::{Column, Event, Mapping, Snapshot, TableMap},
    rowdata::{self, Row, Value},
    store::Store,
    transactions::{Marker, Transaction},
    writer::FileWriter,
};
use anyhow::{Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use mysql_common::{
    binlog::{
        EventStreamReader,
        consts::{BinlogChecksumAlg, BinlogVersion},
        events::{EventData, OptionalMetadataField, RowsEventData, TableMapEvent},
        value::BinlogValue,
    },
    constants::ColumnType,
    io::ParseBuf,
    proto::MyDeserialize,
};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs::{File, Metadata},
    io::{Cursor, Read, Seek, SeekFrom},
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
};
#[derive(Clone, Debug, Default)]
pub struct ScanResult {
    pub added: usize,
    pub next: i64,
    pub observed: i64,
    pub pending: bool,
    pub unchanged: bool,
}
pub struct ScanOptions<'a> {
    pub source: &'a str,
    pub clear: bool,
    pub batch_rows: usize,
    pub batch_bytes: usize,
    pub history: Option<&'a History>,
    pub mapping: &'a Mapping,
    pub cancelled: &'a AtomicBool,
    pub mysql_options: Option<mysql::Opts>,
    pub mysql_pool: Option<&'a mysql::Pool>,
}
fn normalize(raw: &mut [u8]) {
    if raw.len() >= 19 && raw[4] == 15 {
        raw[17] &= !1;
    }
}
pub fn prefix_hash(file: &mut File, size: i64) -> Result<String> {
    ensure!(size >= 4, "invalid prefix length");
    file.seek(SeekFrom::Start(0))?;
    let mut hash = Sha256::new();
    let n = (size as usize).min(23);
    let mut head = vec![0; n];
    file.read_exact(&mut head)?;
    if n == 23 {
        normalize(&mut head[4..]);
    }
    hash.update(head);
    let mut remaining = (size as u64) - n as u64;
    let mut buf = [0; 65536];
    while remaining > 0 {
        let n = (remaining as usize).min(buf.len());
        file.read_exact(&mut buf[..n])?;
        hash.update(&buf[..n]);
        remaining -= n as u64;
    }
    Ok(hex::encode(hash.finalize()))
}
fn verify(file: &File, path: &Path, original: &Metadata, size: i64) -> Result<()> {
    let current = file.metadata()?;
    let named = path.metadata()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        ensure!(
            original.dev() == named.dev() && original.ino() == named.ino(),
            "binlog replaced during scan"
        );
    }
    ensure!(
        current.len() >= size as u64 && named.len() >= size as u64,
        "binlog truncated during scan"
    );
    Ok(())
}
pub fn source_id(dir: &Path, explicit: &str) -> Result<String> {
    if !explicit.trim().is_empty() {
        return Ok(explicit.trim().into());
    }
    Ok(format!("folder-{}", json::path_hash(&dir.canonicalize()?)))
}
pub fn files(dir: &Path) -> Result<Vec<std::path::PathBuf>> {
    let mut out = Vec::new();
    for entry in dir.read_dir()? {
        let path = entry?.path();
        if path.is_file() {
            if let Some(name) = path.file_name().and_then(|n| n.to_str()) {
                if let Ok((prefix, seq)) = metadata::sequence(name) {
                    out.push((prefix, seq, path));
                }
            }
        }
    }
    out.sort_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
    Ok(out.into_iter().map(|x| x.2).collect())
}
pub fn scan_file(
    path: &Path,
    store: &Store,
    mut mysql: Option<&mut mysql::Conn>,
    opts: &ScanOptions<'_>,
    mut progress: impl FnMut(&ScanResult),
) -> Result<ScanResult> {
    ensure!(
        opts.batch_rows > 0 && opts.batch_bytes > 0,
        "batch limits must be positive"
    );
    if let Some(h) = opts.history {
        h.validate()?;
    }
    let mut file = File::open(path)?;
    let mut lazy_mysql = None;
    let mut pooled_mysql = None;
    let original = file.metadata()?;
    ensure!(
        original.is_file() && original.len() >= 4 && original.len() <= i64::MAX as u64,
        "invalid regular binlog file"
    );
    let size = original.len() as i64;
    let mut magic = [0; 4];
    file.read_exact(&mut magic)?;
    ensure!(magic == [0xfe, b'b', b'i', b'n'], "invalid binlog magic");
    let name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| anyhow::anyhow!("invalid file name"))?;
    let mut writer = FileWriter::begin(store, opts.source, name, opts.clear)?;
    let mut tracker = writer.tracker()?;
    let cp = writer.checkpoint.clone();
    let resume = cp.next.max(4);
    let mut result = ScanResult {
        next: resume,
        observed: size,
        ..Default::default()
    };
    if cp.next > 0 {
        ensure!(
            size >= cp.observed && size >= resume,
            "binlog truncated; preserve source or safely clear"
        );
        ensure!(
            prefix_hash(&mut file, resume)? == cp.prefix_hash,
            "indexed prefix changed; use new source/index or safely clear"
        );
        if size == resume {
            verify(&file, path, &original, size)?;
            result.unchanged = true;
            result.pending = resume == 4;
            writer.finish()?;
            return Ok(result);
        }
    }
    let mut reader = EventStreamReader::new(BinlogVersion::Version4);
    let mut prefix = Sha256::new();
    prefix.update(magic);
    let mut header_hash = json::hash(magic);
    let mut start = 4;
    let mut next = 4;
    let mut saw_format = false;
    let mut batch = Vec::new();
    let mut batch_bytes = 0usize;
    let mut updated = BTreeMap::<String, Transaction>::new();
    let mut contexts = BTreeMap::<u64, std::sync::Arc<Snapshot>>::new();
    while start < size {
        ensure!(
            !opts.cancelled.load(Ordering::Relaxed),
            "scan cancelled; committed checkpoint preserved"
        );
        if size - start < 19 {
            result.pending = true;
            break;
        }
        file.seek(SeekFrom::Start(start as u64))?;
        let mut header = [0; 19];
        file.read_exact(&mut header)?;
        let event_size = u32::from_le_bytes(header[9..13].try_into().unwrap()) as i64;
        let kind = header[4];
        ensure!(
            kind <= 41,
            "unsupported event type {kind}; tagged GTID/MariaDB require separate decoder support"
        );
        ensure!(event_size >= 19, "invalid event size at offset {start}");
        ensure!(
            start != 4 || kind == 15,
            "missing format description at offset 4"
        );
        ensure!(kind != 40, "compressed transaction payload unsupported");
        if event_size > size - start {
            result.pending = true;
            break;
        }
        let end = start + event_size;
        ensure!(
            start >= resume || end <= resume,
            "checkpoint not on complete event boundary"
        );
        let mut raw = vec![0; event_size as usize];
        raw[..19].copy_from_slice(&header);
        file.read_exact(&mut raw[19..])?;
        normalize(&mut raw);
        let event = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            reader.read(Cursor::new(&raw))
        }))
        .map_err(|_| anyhow::anyhow!("invalid binary event payload"))?
        .map_err(|_| anyhow::anyhow!("invalid binlog event at offset {start}"))?
        .ok_or_else(|| anyhow::anyhow!("missing binary event"))?;
        let alg = event
            .footer()
            .get_checksum_alg()
            .map_err(|_| anyhow::anyhow!("unsupported checksum algorithm"))?;
        if alg == Some(BinlogChecksumAlg::BINLOG_CHECKSUM_ALG_CRC32) {
            ensure!(
                raw.len() >= 23
                    && crc32fast::hash(&raw[..raw.len() - 4])
                        == u32::from_le_bytes(raw[raw.len() - 4..].try_into().unwrap()),
                "checksum mismatch at offset {start}"
            );
        }
        if kind == 15 {
            ensure!(!saw_format && start == 4, "unexpected format description");
            saw_format = true;
            let mut h = Sha256::new();
            h.update(magic);
            h.update(&raw);
            header_hash = hex::encode(h.finalize());
        }
        let replay = start < resume;
        let timestamp = chrono::DateTime::from_timestamp(event.header().timestamp() as i64, 0)
            .unwrap()
            .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
        let data = event
            .read_data()
            .map_err(|_| anyhow::anyhow!("invalid event body at offset {start}"))?;
        let mut parsed = Vec::new();
        let mut marker = Marker::Other;
        if let Some(data) = data {
            match data {
                EventData::TableMapEvent(t) => {
                    contexts.remove(&t.table_id());
                }
                EventData::QueryEvent(q) => {
                    marker = Marker::Query(
                        String::from_utf8_lossy(q.query_raw()).into_owned(),
                        q.error_code(),
                    );
                }
                EventData::GtidEvent(g) => {
                    let s = hex::encode(g.sid());
                    ensure!(
                        g.gno() > 0 && g.gno() <= i64::MAX as u64,
                        "invalid GTID sequence"
                    );
                    marker = Marker::Gtid(format!(
                        "{}-{}-{}-{}-{}:{}",
                        &s[..8],
                        &s[8..12],
                        &s[12..16],
                        &s[16..20],
                        &s[20..],
                        g.gno()
                    ));
                }
                EventData::AnonymousGtidEvent(_) => marker = Marker::Gtid(String::new()),
                EventData::XidEvent(x) => marker = Marker::Xid(x.xid.to_string()),
                EventData::RowsEvent(rows) if !replay => {
                    let t = reader
                        .get_tme(rows.table_id())
                        .ok_or_else(|| anyhow::anyhow!("row lacks table map"))?;
                    let schema = std::str::from_utf8(t.database_name_raw())
                        .map_err(|_| anyhow::anyhow!("invalid schema name"))?;
                    let table = std::str::from_utf8(t.table_name_raw())
                        .map_err(|_| anyhow::anyhow!("invalid table name"))?;
                    let snapshot = if let Some(h) = opts.history {
                        let s = h.lookup(opts.source, schema, table, name, start)?.clone();
                        validate_map(t, &s.columns)?;
                        ensure!(
                            table_map(t)? == s.table_map,
                            "history table map differs from binlog"
                        );
                        std::sync::Arc::new(s)
                    } else if let Some(s) = contexts.get(&rows.table_id()) {
                        s.clone()
                    } else {
                        if mysql.is_none() && lazy_mysql.is_none() && pooled_mysql.is_none() {
                            if let Some(pool) = opts.mysql_pool {
                                pooled_mysql = Some(pool.get_conn().map_err(|_| {
                                    anyhow::anyhow!("MySQL metadata connection failed")
                                })?);
                            } else if let Some(options) = &opts.mysql_options {
                                lazy_mysql =
                                    Some(mysql::Conn::new(options.clone()).map_err(|_| {
                                        anyhow::anyhow!("MySQL metadata connection failed")
                                    })?);
                            }
                        }
                        let conn = mysql
                            .as_deref_mut()
                            .or(pooled_mysql.as_mut().map(|conn| conn.as_mut()))
                            .or(lazy_mysql.as_mut())
                            .ok_or_else(|| {
                                anyhow::anyhow!(
                                    "metadata unavailable; provide history or MySQL connection"
                                )
                            })?;
                        let target = opts
                            .mapping
                            .get(schema)
                            .filter(|s| !s.is_empty())
                            .map(String::as_str)
                            .unwrap_or(schema);
                        let cols = metadata::load(conn, target, table)?;
                        validate_map(t, &cols)?;
                        let s = Snapshot {
                            version: 1,
                            columns: cols,
                            table_map: table_map(t)?,
                        };
                        s.validate()?;
                        if contexts.len() >= 256 {
                            contexts.clear();
                        }
                        let s = std::sync::Arc::new(s);
                        contexts.insert(rows.table_id(), s.clone());
                        s
                    };
                    parsed = decode_rows(&rows, t, &snapshot)?;
                    for (i, e) in parsed.iter_mut().enumerate() {
                        e.file = name.into();
                        e.pos = event.header().log_pos() as i64;
                        e.timestamp = timestamp.clone();
                        e.schema = schema.into();
                        e.table = table.into();
                        e.source = opts.source.into();
                        e.start = start;
                        e.row_index = i as i64;
                        e.encoding = 2;
                        e.metadata_status = if opts.history.is_some() {
                            "verified"
                        } else {
                            "ordered"
                        }
                        .into();
                        e.table_id = rows.table_id();
                        e.snapshot = Some(snapshot.clone());
                        e.origin = if opts.history.is_some() {
                            "provided"
                        } else {
                            "live"
                        }
                        .into();
                        e.before_key = metadata::key_json(&snapshot.columns, &e.before, 2)?;
                        e.after_key = metadata::key_json(&snapshot.columns, &e.after, 2)?;
                        let key = if e.action == "INSERT" {
                            &e.after_key
                        } else {
                            &e.before_key
                        };
                        let parts: Vec<metadata::KeyPart> = json::strict(key)?;
                        e.pk = if parts.len() == 1
                            && matches!(parts[0].value.kind.as_str(), "integer" | "unsigned")
                        {
                            parts[0].value.value.clone()
                        } else if parts.is_empty() {
                            String::new()
                        } else {
                            key.clone()
                        };
                    }
                    marker = Marker::Rows;
                }
                _ => {}
            }
        }
        if kind == 34 {
            marker = Marker::Gtid(String::new());
        }
        if kind == 38 {
            marker = Marker::Unsupported("xa");
        }
        let row_bytes: usize = parsed
            .iter()
            .map(|e| {
                e.before.len() + e.after.len() + e.pk.len() + e.schema.len() + e.table.len() + 128
            })
            .sum();
        if !replay
            && !batch.is_empty()
            && (batch.len() + parsed.len() > opts.batch_rows
                || batch_bytes + row_bytes > opts.batch_bytes)
        {
            verify(&file, path, &original, size)?;
            writer.write(crate::writer::ScanBatch {
                events: &batch,
                state: &tracker.state,
                updated: &updated,
                next,
                observed: size,
                prefix_hash: &hex::encode(prefix.clone().finalize()),
                header_hash: &header_hash,
            })?;
            result.added += batch.len();
            result.next = next;
            batch.clear();
            batch_bytes = 0;
            updated.clear();
            progress(&result);
        }
        if !replay {
            let observation = tracker.feed(
                Position {
                    file: name.into(),
                    pos: start,
                },
                event_size,
                &timestamp,
                marker,
                parsed.len() as i64,
            )?;
            if let Some((id, ordinal)) = observation.assignment {
                for (i, e) in parsed.iter_mut().enumerate() {
                    e.transaction_id = id.clone();
                    e.ordinal = ordinal + i as i64;
                }
            }
            for t in observation.closed {
                updated.insert(t.id.clone(), t);
            }
            if let Some(t) = &tracker.state.active {
                updated.insert(t.id.clone(), t.clone());
            }
        }
        prefix.update(&raw);
        next = end;
        if end == resume && cp.next > 0 {
            ensure!(
                hex::encode(prefix.clone().finalize()) == cp.prefix_hash
                    && header_hash == cp.header_hash,
                "indexed prefix changed while restoring context"
            );
        }
        if !replay {
            batch.extend(parsed);
            batch_bytes += row_bytes + event_size as usize;
            if batch.len() >= opts.batch_rows
                || updated.len() >= opts.batch_rows
                || batch_bytes >= opts.batch_bytes
            {
                verify(&file, path, &original, size)?;
                writer.write(crate::writer::ScanBatch {
                    events: &batch,
                    state: &tracker.state,
                    updated: &updated,
                    next,
                    observed: size,
                    prefix_hash: &hex::encode(prefix.clone().finalize()),
                    header_hash: &header_hash,
                })?;
                result.added += batch.len();
                result.next = next;
                batch.clear();
                batch_bytes = 0;
                updated.clear();
                progress(&result);
            }
        }
        start = end;
    }
    ensure!(start >= resume, "checkpoint beyond complete prefix");
    if !saw_format {
        result.pending = true;
    }
    ensure!(
        !(result.pending && opts.clear),
        "clear requires complete snapshot"
    );
    ensure!(
        prefix_hash(&mut file, next)? == hex::encode(prefix.clone().finalize()),
        "binlog prefix changed during scan"
    );
    verify(&file, path, &original, size)?;
    writer.write(crate::writer::ScanBatch {
        events: &batch,
        state: &tracker.state,
        updated: &updated,
        next,
        observed: size,
        prefix_hash: &hex::encode(prefix.finalize()),
        header_hash: &header_hash,
    })?;
    writer.finish()?;
    result.added += batch.len();
    result.next = next;
    result.unchanged = cp.next > 0 && result.added == 0 && next == cp.next && size == cp.observed;
    progress(&result);
    Ok(result)
}
fn table_map(t: &TableMapEvent<'_>) -> Result<TableMap> {
    let n = t.columns_count() as usize;
    ensure!(n > 0 && n <= 1024, "table column count exceeds limit");
    let mut types = Vec::new();
    let mut meta = Vec::new();
    let mut nullable = vec![0; n.div_ceil(8)];
    for i in 0..n {
        let kind = t
            .get_raw_column_type(i)
            .map_err(|_| anyhow::anyhow!("invalid column type"))?
            .ok_or_else(|| anyhow::anyhow!("missing column type"))?;
        types.push(kind as u8);
        let bytes = t.get_column_metadata(i).unwrap_or(&[]);
        meta.push(match bytes.len() {
            0 => 0,
            1 => bytes[0] as u16,
            _ => {
                if matches!(kind as u8, 15 | 16 | 253) {
                    u16::from_le_bytes([bytes[0], bytes[1]])
                } else {
                    u16::from_be_bytes([bytes[0], bytes[1]])
                }
            }
        });
        if t.null_bitmask()[i] {
            nullable[i / 8] |= 1 << (i % 8);
        }
    }
    Ok(TableMap {
        types: STANDARD.encode(types),
        meta,
        nullable: STANDARD.encode(nullable),
    })
}
fn validate_map(t: &TableMapEvent<'_>, cols: &[Column]) -> Result<()> {
    metadata::validate_columns(cols)?;
    let map = table_map(t)?;
    let types = STANDARD.decode(&map.types)?;
    ensure!(
        types.len() == cols.len(),
        "binlog and schema column counts differ"
    );
    for (i, c) in cols.iter().enumerate() {
        let k = types[i];
        let compatible = match k {
            1 => c.data_type == "tinyint",
            2 => c.data_type == "smallint",
            3 => matches!(c.data_type.as_str(), "int" | "integer"),
            8 => c.data_type == "bigint",
            9 => c.data_type == "mediumint",
            246 => matches!(c.data_type.as_str(), "decimal" | "numeric"),
            4 => c.data_type == "float",
            5 => c.data_type == "double",
            16 => c.data_type == "bit",
            7 | 17 => c.data_type == "timestamp",
            12 | 18 => c.data_type == "datetime",
            10 => c.data_type == "date",
            11 | 19 => c.data_type == "time",
            13 => c.data_type == "year",
            245 => c.data_type == "json",
            15 | 253 => matches!(c.data_type.as_str(), "varchar" | "varbinary"),
            254 => matches!(c.data_type.as_str(), "char" | "binary" | "enum" | "set"),
            252 => c.data_type.ends_with("blob") || c.data_type.ends_with("text"),
            _ => false,
        };
        ensure!(compatible, "binlog type differs from schema");
        ensure!(
            t.null_bitmask()[i] == c.nullable,
            "nullable metadata differs from binlog"
        );
        let params: Vec<u16> = c
            .column_type
            .split_once('(')
            .and_then(|(_, s)| s.split_once(')'))
            .map(|(s, _)| s.split(',').filter_map(|p| p.trim().parse().ok()).collect())
            .unwrap_or_default();
        let m = map.meta[i];
        ensure!(
            match k {
                246 => params == vec![m >> 8, m & 255],
                16 => params == vec![(m >> 8) * 8 + (m & 255)],
                17..=19 => params.first().copied().unwrap_or(0) == m,
                _ => true,
            },
            "binlog precision/parameters differ from schema"
        );
    }
    for optional in t.iter_optional_meta() {
        match optional.map_err(|_| anyhow::anyhow!("invalid optional table metadata"))? {
            OptionalMetadataField::Signedness(bits) => {
                let mut bit = 0;
                for (i, c) in cols.iter().enumerate() {
                    if t.get_column_type(i)
                        .map_err(|_| anyhow::anyhow!("bad column type"))?
                        .is_some_and(|k| k.is_numeric_type())
                    {
                        ensure!(
                            bit < bits.len()
                                && bits[bit]
                                    == (c.column_type.to_lowercase().contains("unsigned")
                                        || c.data_type == "year"),
                            "binlog signedness differs from schema for column {}",
                            c.name
                        );
                        bit += 1;
                    }
                }
            }
            OptionalMetadataField::ColumnName(names) => {
                let names = names.iter_names().collect::<std::io::Result<Vec<_>>>()?;
                ensure!(
                    names.len() == cols.len()
                        && names
                            .iter()
                            .zip(cols)
                            .all(|(n, c)| n.name_raw() == c.name.as_bytes()),
                    "binlog column names differ from schema"
                );
            }
            OptionalMetadataField::SimplePrimaryKey(keys) => {
                let keys = keys.iter_indexes().collect::<std::io::Result<Vec<_>>>()?;
                ensure!(
                    keys.len() == cols.iter().filter(|c| c.pk_ordinal > 0).count()
                        && keys.iter().enumerate().all(|(i, k)| cols
                            .get(*k as usize)
                            .is_some_and(|c| c.pk_ordinal == i as i64 + 1)),
                    "binlog primary key differs from schema"
                );
            }
            OptionalMetadataField::PrimaryKeyWithPrefix(keys) => {
                let keys = keys.iter_keys().collect::<std::io::Result<Vec<_>>>()?;
                ensure!(
                    keys.len() == cols.iter().filter(|c| c.pk_ordinal > 0).count()
                        && keys.iter().enumerate().all(|(i, k)| k.prefix_length() == 0
                            && cols
                                .get(k.column_index() as usize)
                                .is_some_and(|c| c.pk_ordinal == i as i64 + 1)),
                    "binlog primary key prefix/order differs from schema"
                );
            }
            _ => {}
        }
    }
    Ok(())
}
fn decode_rows<'a>(
    rows: &'a RowsEventData<'a>,
    t: &'a TableMapEvent<'a>,
    s: &Snapshot,
) -> Result<Vec<Event>> {
    ensure!(
        !matches!(rows, RowsEventData::PartialUpdateRowsEvent(_)),
        "partial JSON updates unsupported"
    );
    let n = s.columns.len();
    ensure!(
        rows.num_columns() as usize == n,
        "row column count differs from table map"
    );
    for bits in [rows.columns_before_image(), rows.columns_after_image()]
        .into_iter()
        .flatten()
    {
        ensure!(bits.len() == n && bits.all(), "full row image required");
    }
    let update = rows.columns_before_image().is_some() && rows.columns_after_image().is_some();
    let insert = rows.columns_before_image().is_none();
    let mut buf = ParseBuf(rows.rows_data());
    let mut events = Vec::new();
    while !buf.is_empty() {
        let before_len = buf.len();
        let first = decode_image(&mut buf, t, s)?;
        let (before, after) = if update {
            (
                rowdata::encode(&first)?,
                rowdata::encode(&decode_image(&mut buf, t, s)?)?,
            )
        } else if insert {
            (String::new(), rowdata::encode(&first)?)
        } else {
            (rowdata::encode(&first)?, String::new())
        };
        ensure!(buf.len() < before_len, "row decoder made no progress");
        events.push(Event {
            action: if update {
                "UPDATE"
            } else if insert {
                "INSERT"
            } else {
                "DELETE"
            }
            .into(),
            before,
            after,
            ..Default::default()
        });
    }
    ensure!(!events.is_empty(), "empty row event");
    Ok(events)
}
fn decode_image<'a>(buf: &mut ParseBuf<'a>, t: &'a TableMapEvent<'a>, s: &Snapshot) -> Result<Row> {
    let null_len = s.columns.len().div_ceil(8);
    ensure!(buf.len() >= null_len, "incomplete null bitmap");
    let nulls = buf.0[..null_len].to_vec();
    buf.0 = &buf.0[null_len..];
    let mut out = Row::new();
    for (i, c) in s.columns.iter().enumerate() {
        let v = if nulls[i / 8] & (1 << (i % 8)) != 0 {
            Value::new("null", "")
        } else {
            let mut kind = t
                .get_column_type(i)
                .map_err(|_| anyhow::anyhow!("bad column type"))?
                .ok_or_else(|| anyhow::anyhow!("column type absent"))?;
            let meta = t.get_column_metadata(i).unwrap_or(&[]);
            if kind == ColumnType::MYSQL_TYPE_DATE {
                kind = ColumnType::MYSQL_TYPE_NEWDATE;
            }
            if kind == ColumnType::MYSQL_TYPE_YEAR {
                ensure!(!buf.is_empty(), "missing YEAR byte");
                let y = buf.0[0];
                buf.0 = &buf.0[1..];
                Value::new(
                    "integer",
                    if y == 0 { 0 } else { 1900 + y as i64 }.to_string(),
                )
            } else {
                let raw = BinlogValue::deserialize(
                    (
                        kind,
                        meta,
                        c.column_type.to_lowercase().contains("unsigned"),
                        false,
                    ),
                    buf,
                )
                .map_err(|_| anyhow::anyhow!("invalid/incomplete row value"))?;
                let raw = mysql_common::value::Value::try_from(raw)
                    .map_err(|_| anyhow::anyhow!("unsupported JSON row value"))?;
                encode_value(c, raw)?
            }
        };
        v.validate()?;
        out.insert(c.name.clone(), v);
    }
    Ok(out)
}
fn encode_value(c: &Column, raw: mysql_common::value::Value) -> Result<Value> {
    use mysql_common::value::Value as M;
    Ok(match raw {
        M::NULL => Value::new("null", ""),
        M::Int(n) => Value::new(
            if matches!(c.data_type.as_str(), "bit" | "set") || c.column_type.contains("unsigned") {
                "unsigned"
            } else if c.data_type == "timestamp" {
                "timestamp"
            } else {
                "integer"
            },
            if c.data_type == "timestamp" {
                if n == 0 {
                    return Ok(Value::new("temporal", "0000-00-00 00:00:00"));
                }
                format!("{n}.000000")
            } else {
                n.to_string()
            },
        ),
        M::UInt(n) => Value::new("unsigned", n.to_string()),
        M::Float(n) => Value::float(n as f64),
        M::Double(n) => Value::float(n),
        M::Bytes(bytes) => match c.data_type.as_str() {
            "decimal" | "numeric" => Value::new(
                "decimal",
                String::from_utf8(bytes).map_err(|_| anyhow::anyhow!("invalid decimal bytes"))?,
            ),
            "binary" | "varbinary" | "tinyblob" | "blob" | "mediumblob" | "longblob" => {
                Value::new("binary", STANDARD.encode(bytes))
            }
            "bit" | "set" => {
                ensure!(bytes.len() <= 8, "bit/set exceeds 64 bits");
                let mut n = 0u64;
                if c.data_type == "bit" {
                    for b in bytes {
                        n = (n << 8) | b as u64;
                    }
                } else {
                    for (i, b) in bytes.iter().enumerate() {
                        n |= (*b as u64) << (i * 8);
                    }
                }
                Value::new("unsigned", n.to_string())
            }
            "timestamp" => {
                let s = String::from_utf8(bytes)?;
                let (sec, f) = s.split_once('.').unwrap_or((&s, ""));
                if sec == "0" && f.bytes().all(|b| b == b'0') {
                    Value::new("temporal", "0000-00-00 00:00:00")
                } else {
                    Value::new("timestamp", format!("{sec}.{f:0<6}"))
                }
            }
            "json" => Value::new("json", String::from_utf8(bytes)?),
            "enum" | "year" => Value::new("integer", String::from_utf8(bytes)?),
            _ => {
                ensure!(
                    !c.charset.is_empty()
                        && (!c.charset.starts_with("utf8") || std::str::from_utf8(&bytes).is_ok()),
                    "text charset/UTF-8 mismatch"
                );
                Value::text(&bytes, &c.charset)
            }
        },
        M::Date(y, m, d, h, min, sec, micro) => Value::new(
            "temporal",
            if c.data_type == "date" {
                format!("{y:04}-{m:02}-{d:02}")
            } else {
                format!(
                    "{y:04}-{m:02}-{d:02} {h:02}:{min:02}:{sec:02}{}",
                    if micro == 0 {
                        String::new()
                    } else {
                        format!(".{micro:06}")
                    }
                )
            },
        ),
        M::Time(negative, days, h, m, s, micro) => Value::new(
            "temporal",
            format!(
                "{}{:02}:{m:02}:{s:02}{}",
                if negative { "-" } else { "" },
                days * 24 + h as u32,
                if micro == 0 {
                    String::new()
                } else {
                    format!(".{micro:06}")
                }
            ),
        ),
    })
}
