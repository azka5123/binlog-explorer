use base64::{Engine, engine::general_purpose::STANDARD};
use binlog_explorer::{
    json,
    metadata::{History, HistoryEntry, Position},
    model::{Column, Event, Filter, Snapshot, TableMap},
    operations::{Options, Plan},
    parser::{self, ScanOptions},
    rowdata::{self, Row, Value},
    sqlgen,
    store::Store,
    transactions::{Marker, Tracker},
};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::atomic::AtomicBool,
};
fn fixture_root() -> PathBuf {
    std::env::var_os("BEX_RUST_FIXTURES")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/rust"))
}

#[test]
fn exact_numbers_and_binary_survive_json_and_sql() {
    let mut row = Row::new();
    row.insert("id".into(), Value::new("unsigned", "18446744073709551615"));
    row.insert(
        "amount".into(),
        Value::new("decimal", "12345678901234567890.123456789"),
    );
    row.insert("payload".into(), Value::new("binary", "AP8n"));
    row.insert(
        "text".into(),
        Value::text("<&>雪\\\n".as_bytes(), "utf8mb4"),
    );
    let encoded = rowdata::encode(&row).unwrap();
    assert!(encoded.contains("\\u003c"));
    assert_eq!(rowdata::decode(&encoded, 2).unwrap(), row);
    assert_eq!(
        sqlgen::literal(&row["amount"], 2).unwrap(),
        "12345678901234567890.123456789"
    );
    assert_eq!(sqlgen::literal(&row["payload"], 2).unwrap(), "X'00ff27'");
    assert!(
        sqlgen::literal(&row["text"], 2)
            .unwrap()
            .starts_with("CONVERT(X'")
    );
    assert_eq!(
        rowdata::decode(r#"{"x":18446744073709551615}"#, 1).unwrap()["x"].value,
        "18446744073709551615"
    );
}
#[test]
fn strict_rows_reject_ambiguous_or_injectable_values() {
    for raw in [
        r#"{"x":{"type":"integer","value":"1"},"x":{"type":"integer","value":"2"}}"#,
        r#"{"x":{"type":"integer","type":"unsigned","value":"1"}}"#,
        r#"{"x":{"type":"integer","value":"1; DROP TABLE t"}}"#,
        r#"{"x":{"type":"text","value":"x","charset":"utf8;DROP"}}"#,
        r#"{"x":{"type":"integer","value":"1","extra":"x"}}"#,
        r#"{"x":{"type":"binary","value":"//=="}}"#,
        r#"{"x":{"type":"float","value":"NaN"}}"#,
        r#"{"x":{"type":"null","value":"1"}}"#,
        "{}",
        "[]",
        r#"{"x":{"type":"integer","value":"1"}} {}"#,
    ] {
        assert!(
            rowdata::decode(raw, 2).is_err(),
            "accepted invalid typed image"
        );
    }
    assert!(rowdata::decode(r#"{"x":null}"#, 3).is_err());
    assert!(json::strict::<serde_json::Value>(r#"{"x":{"a":1,"a":2}}"#).is_err());
}
#[test]
fn inverse_sql_checks_complete_images_and_escapes_identifiers() {
    let image = r#"{"id":{"type":"integer","value":"1"},"note":{"type":"null"}}"#;
    let e = Event {
        schema: "s`name".into(),
        table: "t".into(),
        action: "INSERT".into(),
        after: image.into(),
        encoding: 2,
        ..Default::default()
    };
    assert_eq!(
        sqlgen::generate(&e, &BTreeMap::new(), true, true).unwrap(),
        "DELETE FROM `s``name`.`t` WHERE `id` = 1 AND `note` IS NULL LIMIT 1"
    );
    let e = Event {
        action: "UPDATE".into(),
        before: r#"{"id":{"type":"integer","value":"1"}}"#.into(),
        ..e
    };
    assert!(sqlgen::generate(&e, &BTreeMap::new(), true, true).is_err());
}
fn column() -> Column {
    Column {
        name: "id".into(),
        data_type: "int".into(),
        column_type: "int".into(),
        charset: String::new(),
        collation: String::new(),
        nullable: false,
        generated: false,
        pk_ordinal: 1,
    }
}
fn snapshot() -> Snapshot {
    Snapshot {
        version: 1,
        columns: vec![column()],
        table_map: TableMap {
            types: STANDARD.encode([3]),
            meta: vec![0],
            nullable: STANDARD.encode([0]),
        },
    }
}
fn history() -> History {
    History {
        version: 1,
        entries: vec![HistoryEntry {
            source_id: "test".into(),
            schema: "s".into(),
            table: "t".into(),
            from: Position {
                file: "binlog.000001".into(),
                pos: 4,
            },
            to: Position {
                file: "binlog.000100".into(),
                pos: 4,
            },
            snapshot: snapshot(),
        }],
    }
}
#[test]
fn snapshot_required_flags_hash_and_key_order_are_strict() {
    let s = snapshot();
    let (raw, hash) = s.canonical().unwrap();
    assert_eq!(json::hash(&raw), hash);
    assert_eq!(Snapshot::decode(&raw).unwrap(), s);
    assert!(Snapshot::decode(&raw.replace("\"nullable\":false,", "")).is_err());
    let key = binlog_explorer::metadata::key_json(
        &s.columns,
        r#"{"id":{"type":"integer","value":"42"}}"#,
        2,
    )
    .unwrap();
    assert_eq!(
        binlog_explorer::metadata::key_filter(&key).unwrap(),
        r#"{"id":{"type":"integer","value":"42"}}"#
    );
    let mut h = history();
    h.entries.push(h.entries[0].clone());
    assert!(h.validate().is_err());
}
fn append(data: &mut Vec<u8>, kind: u8, body: &[u8]) {
    let mut h = [0; 19];
    h[..4].copy_from_slice(&1794186000u32.to_le_bytes());
    h[4] = kind;
    h[5..9].copy_from_slice(&123u32.to_le_bytes());
    h[9..13].copy_from_slice(&((19 + body.len()) as u32).to_le_bytes());
    data.extend(h);
    data.extend(body);
}
fn base() -> Vec<u8> {
    let mut d = vec![0xfe, b'b', b'i', b'n'];
    let mut f = vec![0; 102];
    f[..2].copy_from_slice(&4u16.to_le_bytes());
    f[2..13].copy_from_slice(b"8.0.36-test");
    f[56] = 19;
    f[75] = 8;
    f[86] = 10;
    f[87] = 10;
    f[88] = 10;
    append(&mut d, 15, &f);
    append(
        &mut d,
        19,
        &[1, 0, 0, 0, 0, 0, 0, 0, 1, b's', 0, 1, b't', 0, 1, 3, 0, 0],
    );
    d
}
fn row(d: &mut Vec<u8>, value: u32) {
    let mut b = vec![1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 1, 1, 0];
    b.extend(value.to_le_bytes());
    append(d, 30, &b);
}
fn query(d: &mut Vec<u8>, q: &str) {
    let mut b = vec![0; 13];
    b[8] = 1;
    b.extend([b's', 0]);
    b.extend(q.as_bytes());
    append(d, 2, &b);
}
fn scan(path: &Path, store: &Store, clear: bool) -> anyhow::Result<parser::ScanResult> {
    let h = history();
    let map = BTreeMap::new();
    let cancel = AtomicBool::new(false);
    parser::scan_file(
        path,
        store,
        None,
        &ScanOptions {
            source: "test",
            clear,
            batch_rows: 1,
            batch_bytes: 1048576,
            history: Some(&h),
            mapping: &map,
            cancelled: &cancel,
            mysql_options: None,
            mysql_pool: None,
        },
        |_| {},
    )
}
#[test]
fn scan_append_pending_retry_preserves_ids_and_hashes() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("binlog.000001");
    let store = Store::open(&dir.path().join("index.db"), true).unwrap();
    let mut data = base();
    query(&mut data, "BEGIN");
    row(&mut data, 10);
    std::fs::write(&path, &data).unwrap();
    assert_eq!(scan(&path, &store, false).unwrap().added, 1);
    let first = store.query(&Filter::default(), 0).unwrap();
    let id = first[0].id;
    assert!(scan(&path, &store, false).unwrap().unchanged);
    let prefix = data.len();
    row(&mut data, 20);
    std::fs::write(&path, &data[..prefix + 8]).unwrap();
    let pending = scan(&path, &store, false).unwrap();
    assert!(pending.pending);
    assert_eq!(pending.added, 0);
    assert!(scan(&path, &store, false).unwrap().unchanged);
    query(&mut data, "COMMIT");
    std::fs::write(&path, &data).unwrap();
    let resumed = scan(&path, &store, false).unwrap();
    assert_eq!(resumed.added, 1);
    assert!(!resumed.pending);
    let events = store.query(&Filter::default(), 0).unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].id, id);
    assert_eq!(events[1].pk, "20");
    assert!(Plan::prepare(&store, events, Options::default()).is_ok());
    let saved = data.clone();
    data[prefix - 1] ^= 1;
    std::fs::write(&path, &data).unwrap();
    assert!(scan(&path, &store, false).is_err());
    std::fs::write(&path, &saved).unwrap();
    assert_eq!(store.query(&Filter::default(), 0).unwrap().len(), 2);
}
#[test]
fn clear_is_atomic_and_cannot_break_cross_file_transactions() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&dir.path().join("i.db"), true).unwrap();
    let p = dir.path().join("binlog.000001");
    let mut first = base();
    query(&mut first, "BEGIN");
    row(&mut first, 1);
    std::fs::write(&p, &first).unwrap();
    scan(&p, &store, false).unwrap();
    let q = dir.path().join("binlog.000002");
    let mut second = base();
    row(&mut second, 2);
    query(&mut second, "COMMIT");
    std::fs::write(&q, &second).unwrap();
    scan(&q, &store, false).unwrap();
    assert!(scan(&p, &store, true).is_err());
    let events = store.query(&Filter::default(), 0).unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].transaction_id, events[1].transaction_id);
    let plan = Plan::prepare(&store, events.clone(), Options::default()).unwrap();
    assert_eq!(plan.groups.len(), 1);
    assert!(Plan::prepare(&store, vec![events[0].clone()], Options::default()).is_err());
    assert!(
        Plan::prepare(
            &store,
            vec![events[0].clone()],
            Options {
                allow_partial: true,
                ..Default::default()
            }
        )
        .is_ok()
    );
    let mut sql = Vec::new();
    plan.write_sql(&mut sql).unwrap();
    assert!(
        String::from_utf8(sql)
            .unwrap()
            .contains("selected:2/2 partial:false")
    );
}
#[test]
fn pagination_freezes_high_water_and_rejects_changed_filter() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(&dir.path().join("i.db"), true).unwrap();
    let p = dir.path().join("binlog.000001");
    let mut data = base();
    row(&mut data, 1);
    row(&mut data, 2);
    std::fs::write(&p, &data).unwrap();
    scan(&p, &store, false).unwrap();
    let page = store.page(&Filter::default(), 1, "").unwrap();
    assert_eq!(page.events.len(), 1);
    assert!(!page.next_cursor.is_empty());
    assert!(page.events[0].after.is_empty());
    row(&mut data, 3);
    std::fs::write(&p, &data).unwrap();
    scan(&p, &store, false).unwrap();
    let next = store
        .page(&Filter::default(), 1, &page.next_cursor)
        .unwrap();
    assert_eq!(next.events[0].pk, "2");
    assert!(next.next_cursor.is_empty());
    assert_eq!(next.high_water, page.high_water);
    assert!(
        store
            .page(
                &Filter {
                    source: "other".into(),
                    ..Default::default()
                },
                1,
                &page.next_cursor
            )
            .is_err()
    );
    assert_eq!(
        store.page(&Filter::default(), 50, "").unwrap().events.len(),
        3
    );
    assert!(store.detail(1, "other").is_err());
    assert!(store.page(&Filter::default(), 201, "").is_err());
}
#[test]
fn tracker_preserves_cross_rotation_state_and_rejects_gaps() {
    let mut tracker = Tracker::new("test").unwrap();
    let time = "2026-11-09T01:00:00Z";
    tracker
        .feed(
            Position {
                file: "binlog.000001".into(),
                pos: 4,
            },
            19,
            time,
            Marker::Query("BEGIN".into(), 0),
            0,
        )
        .unwrap();
    tracker
        .feed(
            Position {
                file: "binlog.000001".into(),
                pos: 23,
            },
            19,
            time,
            Marker::Rows,
            1,
        )
        .unwrap();
    let raw = json::canonical(&tracker.state).unwrap();
    let mut restored = Tracker::restore(&raw).unwrap();
    assert!(restored.enter_file("binlog.000003").is_err());
    restored.enter_file("binlog.000002").unwrap();
    let obs = restored
        .feed(
            Position {
                file: "binlog.000002".into(),
                pos: 4,
            },
            19,
            time,
            Marker::Xid("1".into()),
            0,
        )
        .unwrap();
    assert_eq!(obs.closed[0].status, "committed");
    assert_eq!(obs.closed[0].row_count, 1);
    assert!(Tracker::restore(&raw.replace("\"row_count\":1", "\"row_count\":-1")).is_err());
}
#[test]
fn stale_writers_and_valid_hash_invalid_state_are_rejected() {
    use binlog_explorer::writer::{FileWriter, ScanBatch};
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("index.db");
    let store = Store::open(&path, true).unwrap();
    let mut first = FileWriter::begin(&store, "test", "binlog.000001", false).unwrap();
    let mut stale = FileWriter::begin(&store, "test", "binlog.000001", false).unwrap();
    let mut tracker = first.tracker().unwrap();
    stale.tracker().unwrap();
    tracker
        .feed(
            Position {
                file: "binlog.000001".into(),
                pos: 4,
            },
            19,
            "2026-11-09T01:00:00Z",
            Marker::Other,
            0,
        )
        .unwrap();
    let updated = BTreeMap::new();
    let prefix = "a".repeat(64);
    let header = "b".repeat(64);
    first
        .write(ScanBatch {
            events: &[],
            state: &tracker.state,
            updated: &updated,
            next: 23,
            observed: 23,
            prefix_hash: &prefix,
            header_hash: &header,
        })
        .unwrap();
    first.finish().unwrap();
    assert!(
        stale
            .write(ScanBatch {
                events: &[],
                state: &tracker.state,
                updated: &updated,
                next: 23,
                observed: 23,
                prefix_hash: &prefix,
                header_hash: &header
            })
            .is_err()
    );
    drop(first);
    drop(stale);
    let db = rusqlite::Connection::open(&path).unwrap();
    let raw = json::canonical(&tracker.state)
        .unwrap()
        .replace("\"version\":1", "\"version\":2");
    db.execute(
        "UPDATE transaction_file_checkpoints SET state_json=?,state_sha256=?",
        rusqlite::params![raw, json::hash(&raw)],
    )
    .unwrap();
    assert!(
        FileWriter::begin(&store, "test", "binlog.000001", false)
            .unwrap()
            .tracker()
            .is_err()
    );
}
#[test]
fn failed_batch_rolls_back_and_retry_preserves_file_and_event_ids() {
    use binlog_explorer::writer::{FileWriter, ScanBatch};
    let temp = tempfile::tempdir().unwrap();
    let store = Store::open(&temp.path().join("index.db"), true).unwrap();
    let mut writer = FileWriter::begin(&store, "test", "binlog.000001", false).unwrap();
    let mut tracker = writer.tracker().unwrap();
    let time = "2026-11-09T01:00:00Z";
    tracker
        .feed(
            Position {
                file: "binlog.000001".into(),
                pos: 4,
            },
            19,
            time,
            Marker::Query("BEGIN".into(), 0),
            0,
        )
        .unwrap();
    let obs = tracker
        .feed(
            Position {
                file: "binlog.000001".into(),
                pos: 23,
            },
            19,
            time,
            Marker::Rows,
            1,
        )
        .unwrap();
    let (id, ordinal) = obs.assignment.unwrap();
    let active = tracker.state.active.as_ref().unwrap();
    let updated = BTreeMap::from([(active.id.clone(), active.clone())]);
    let mut event = Event {
        file: "binlog.000001".into(),
        timestamp: time.into(),
        schema: "s".into(),
        table: "t".into(),
        action: "INSERT".into(),
        after: r#"{"id":{"type":"integer","value":"invalid"}}"#.into(),
        start: 23,
        row_index: 0,
        encoding: 2,
        metadata_status: "ordered".into(),
        transaction_id: id,
        ordinal,
        ..Default::default()
    };
    let prefix = "a".repeat(64);
    let header = "b".repeat(64);
    assert!(
        writer
            .write(ScanBatch {
                events: &[event.clone()],
                state: &tracker.state,
                updated: &updated,
                next: 42,
                observed: 42,
                prefix_hash: &prefix,
                header_hash: &header
            })
            .is_err()
    );
    assert_eq!(writer.checkpoint.file_id, 0);
    event.after = r#"{"id":{"type":"integer","value":"1"}}"#.into();
    writer
        .write(ScanBatch {
            events: &[event],
            state: &tracker.state,
            updated: &updated,
            next: 42,
            observed: 42,
            prefix_hash: &prefix,
            header_hash: &header,
        })
        .unwrap();
    writer.finish().unwrap();
    let events = store.query(&Filter::default(), 0).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].id, 1);
}
#[test]
fn legacy_version_markers_and_column_types_are_verified() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("bad.db");
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch(include_str!("../../src/schema/legacy.sql"))
        .unwrap();
    db.execute_batch("CREATE TABLE binlog_sources(id TEXT PRIMARY KEY,label TEXT)")
        .unwrap();
    assert!(Store::open(&path, false).is_err());
    let p = temp.path().join("wrong.db");
    let db = rusqlite::Connection::open(&p).unwrap();
    let schema = include_str!("../../src/schema/legacy.sql")
        .replace("pos INTEGER NOT NULL", "pos TEXT NOT NULL");
    db.execute_batch(&schema).unwrap();
    assert!(Store::open(&p, false).is_err());
}
#[test]
fn legacy_indexes_require_explicit_backup_migration() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path().join("legacy.db");
    let db = rusqlite::Connection::open(&p).unwrap();
    db.execute_batch(include_str!("../../src/schema/legacy.sql"))
        .unwrap();
    db.execute("INSERT INTO events(file,pos,timestamp,action,schema_name,table_name,after_json) VALUES('binlog.000001',10,'2026-11-09T01:00:00Z','INSERT','s','t','{\"id\":1}')",[]).unwrap();
    drop(db);
    let store = Store::open(&p, false).unwrap();
    assert_eq!(store.version, 0);
    assert_eq!(store.query(&Filter::default(), 50).unwrap().len(), 1);
    assert!(
        store
            .query(
                &Filter {
                    source: "test".into(),
                    ..Default::default()
                },
                50
            )
            .is_err()
    );
    drop(store);
    let mut store = Store::open(&p, true).unwrap();
    let backup = dir.path().join("backup.db");
    store.migrate(&backup).unwrap();
    assert_eq!(store.version, 3);
    assert_eq!(Store::open(&backup, false).unwrap().version, 0);
    let events = store.query(&Filter::default(), 50).unwrap();
    assert_eq!(events[0].id, 1);
    assert!(Plan::prepare(&store, events, Options::default()).is_err());
}
#[test]
fn go_sql_and_index_parity() {
    let dir = fixture_root();
    let cases: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(dir.join("sql-parity.json")).unwrap())
            .unwrap();
    for c in cases.as_array().unwrap() {
        let g = &c["Event"];
        let e = Event {
            id: g["ID"].as_i64().unwrap(),
            schema: g["SchemaName"].as_str().unwrap().into(),
            table: g["TableName"].as_str().unwrap().into(),
            action: g["Action"].as_str().unwrap().into(),
            before: g["BeforeJSON"].as_str().unwrap().into(),
            after: g["AfterJSON"].as_str().unwrap().into(),
            encoding: g["RowEncodingVersion"].as_i64().unwrap(),
            metadata_status: g["MetadataStatus"].as_str().unwrap().into(),
            ..Default::default()
        };
        for (name, reverse, strict) in [
            ("Restore", true, false),
            ("Recover", false, false),
            ("RestoreStrict", true, true),
            ("RecoverStrict", false, true),
        ] {
            assert_eq!(
                sqlgen::generate(&e, &BTreeMap::new(), reverse, strict).unwrap(),
                c[name].as_str().unwrap()
            );
        }
    }
    let store = Store::open(&dir.join("go-v3.db"), false).unwrap();
    let events = store.query(&Filter::default(), 0).unwrap();
    assert_eq!(events.len(), 2);
    assert!(Plan::prepare(&store, events, Options::default()).is_ok());
}
#[test]
fn go_scan_events_transactions_and_checkpoint_hashes_match() {
    let dir = fixture_root();
    let temp = tempfile::tempdir().unwrap();
    let store = Store::open(&temp.path().join("rust.db"), true).unwrap();
    let history = History::load(&dir.join("history.json")).unwrap();
    let map = BTreeMap::new();
    let cancel = AtomicBool::new(false);
    let opts = ScanOptions {
        source: "test",
        clear: false,
        batch_rows: 1,
        batch_bytes: 1048576,
        history: Some(&history),
        mapping: &map,
        cancelled: &cancel,
        mysql_options: None,
        mysql_pool: None,
    };
    for path in parser::files(&dir.join("binlog")).unwrap() {
        parser::scan_file(&path, &store, None, &opts, |_| {}).unwrap();
    }
    let expected: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(dir.join("scan-events.json")).unwrap())
            .unwrap();
    let actual = store.query(&Filter::default(), 0).unwrap();
    assert_eq!(actual.len(), expected.as_array().unwrap().len());
    for (e, g) in actual.iter().zip(expected.as_array().unwrap()) {
        assert_eq!(e.file, g["File"].as_str().unwrap());
        assert_eq!(e.before, g["BeforeJSON"].as_str().unwrap());
        assert_eq!(e.after, g["AfterJSON"].as_str().unwrap());
        assert_eq!(e.transaction_id, g["TransactionID"].as_str().unwrap());
        assert_eq!(e.ordinal, g["TransactionOrdinal"].as_i64().unwrap());
        assert_eq!(e.start, g["EventStartPos"].as_i64().unwrap());
        assert_eq!(e.before_key, g["BeforeKeyJSON"].as_str().unwrap());
        assert_eq!(e.after_key, g["AfterKeyJSON"].as_str().unwrap());
        assert_eq!(
            e.snapshot.as_ref().unwrap().canonical().unwrap().0,
            Snapshot::decode(&serde_json::to_string(&g["Snapshot"]).unwrap())
                .unwrap()
                .canonical()
                .unwrap()
                .0
        );
    }
    let go = rusqlite::Connection::open(dir.join("go-scan.db")).unwrap();
    let rust = rusqlite::Connection::open(temp.path().join("rust.db")).unwrap();
    for sql in [
        "SELECT file_name,next_pos,prefix_sha256,header_sha256 FROM binlog_files ORDER BY file_sequence",
        "SELECT b.file_name,c.next_pos,c.state_json,c.state_sha256 FROM transaction_file_checkpoints c JOIN binlog_files b ON b.id=c.file_id ORDER BY b.file_sequence",
    ] {
        let read = |db: &rusqlite::Connection| {
            db.prepare(sql)
                .unwrap()
                .query_map([], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, i64>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                    ))
                })
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap()
        };
        assert_eq!(read(&go), read(&rust));
    }
}
#[test]
fn rust_resumes_go_checkpoint_without_replacing_original_ids() {
    let dir = fixture_root();
    let temp = tempfile::tempdir().unwrap();
    let index = temp.path().join("resume.db");
    std::fs::copy(dir.join("go-first.db"), &index).unwrap();
    let store = Store::open(&index, true).unwrap();
    let history = History::load(&dir.join("history.json")).unwrap();
    let map = BTreeMap::new();
    let cancel = AtomicBool::new(false);
    let opts = ScanOptions {
        source: "test",
        clear: false,
        batch_rows: 1,
        batch_bytes: 1048576,
        history: Some(&history),
        mapping: &map,
        cancelled: &cancel,
        mysql_options: None,
        mysql_pool: None,
    };
    let first = store.query(&Filter::default(), 0).unwrap();
    assert_eq!(first.len(), 1);
    parser::scan_file(
        &dir.join("binlog/binlog.000002"),
        &store,
        None,
        &opts,
        |_| {},
    )
    .unwrap();
    let events = store.query(&Filter::default(), 0).unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0].id, first[0].id);
    assert_eq!(events[0].after, first[0].after);
    assert!(Plan::prepare(&store, events, Options::default()).is_ok());
    drop(store);
    assert_eq!(
        Store::open(&index, false)
            .unwrap()
            .query(&Filter::default(), 0)
            .unwrap()
            .len(),
        2
    );
}
#[cfg(feature = "desktop")]
#[test]
fn desktop_initial_layout_renders_without_a_database_connection() {
    let context = eframe::egui::Context::default();
    let mut config = binlog_explorer::config::Config::default();
    config.normalize().unwrap();
    let temp = tempfile::tempdir().unwrap();
    let mut app = binlog_explorer::desktop::Desktop::new(
        config,
        temp.path().join("config.yaml"),
        temp.path().join("absent.db"),
        String::new(),
        String::new(),
        None,
    );
    for size in [[1280.0, 800.0], [900.0, 600.0], [1600.0, 900.0]] {
        let input = eframe::egui::RawInput {
            screen_rect: Some(eframe::egui::Rect::from_min_size(
                eframe::egui::Pos2::ZERO,
                eframe::egui::vec2(size[0], size[1]),
            )),
            ..Default::default()
        };
        let output = context.run(input, |ctx| app.render(ctx));
        assert!(!output.shapes.is_empty());
    }
    assert!(!temp.path().join("absent.db").exists());
}

#[test]
fn generated_snapshot_is_inspectable_but_replay_is_rejected() {
    let mut s = snapshot();
    s.columns[0].generated = true;
    s.columns[0].pk_ordinal = 0;
    let raw = r#"{"id":{"type":"integer","value":"1"}}"#;
    let mut e = Event {
        action: "INSERT".into(),
        after: raw.into(),
        encoding: 2,
        metadata_status: "ordered".into(),
        origin: "live".into(),
        table_id: 1,
        after_key: binlog_explorer::metadata::key_json(&s.columns, raw, 2).unwrap(),
        snapshot: Some(std::sync::Arc::new(s.clone())),
        ..Default::default()
    };
    assert!(binlog_explorer::metadata::validate_snapshot_event(&e).is_ok());
    assert!(binlog_explorer::metadata::check_event(&e, &s.columns).is_err());
    e.metadata_status = "verified".into();
    assert!(binlog_explorer::metadata::validate_snapshot_event(&e).is_err());
    e.origin = "provided".into();
    assert!(binlog_explorer::metadata::validate_snapshot_event(&e).is_ok());
    e.snapshot = None;
    assert!(binlog_explorer::metadata::validate_snapshot_event(&e).is_err());
}

#[test]
fn generated_rows_survive_index_roundtrip_and_unchanged_scan_is_offline() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("binlog.000001");
    let mut data = base();
    row(&mut data, 1);
    query(&mut data, "COMMIT");
    std::fs::write(&path, data).unwrap();
    let store = Store::open(&temp.path().join("index.db"), true).unwrap();
    let mut h = history();
    h.entries[0].snapshot.columns[0].generated = true;
    h.entries[0].snapshot.columns[0].pk_ordinal = 0;
    let map = BTreeMap::new();
    let cancel = AtomicBool::new(false);
    let mut opts = ScanOptions {
        source: "test",
        clear: false,
        batch_rows: 1,
        batch_bytes: 1048576,
        history: Some(&h),
        mapping: &map,
        cancelled: &cancel,
        mysql_options: None,
        mysql_pool: None,
    };
    parser::scan_file(&path, &store, None, &opts, |_| {}).unwrap();
    let events = store.query(&Filter::default(), 0).unwrap();
    assert!(events[0].snapshot.as_ref().unwrap().columns[0].generated);
    assert!(sqlgen::generate(&events[0], &map, false, true).is_err());
    let mut config = binlog_explorer::config::Config::default();
    config.normalize().unwrap();
    let pool = config
        .metadata_pool("mysql://root@127.0.0.1:1/test")
        .unwrap();
    opts.history = None;
    opts.mysql_pool = Some(&pool);
    assert!(
        parser::scan_file(&path, &store, None, &opts, |_| {})
            .unwrap()
            .unchanged
    );
    let db = rusqlite::Connection::open(temp.path().join("index.db")).unwrap();
    db.execute("UPDATE events SET schema_snapshot_id=NULL", [])
        .unwrap();
    assert!(store.query(&Filter::default(), 0).is_err());
}
