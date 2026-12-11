use binlog_explorer::{
    config::Config,
    executor,
    model::Filter,
    operations::{Options, Plan},
    parser::{self, ScanOptions},
    store::Store,
};
use mysql::{Conn, OptsBuilder, prelude::Queryable};
use std::{path::PathBuf, sync::atomic::AtomicBool};

// This test only accepts the socket of the disposable container created by our script.
#[test]
fn native_binlog_decode_replay_restore_and_atomic_rollback() {
    let Ok(socket) = std::env::var("BEX_MYSQL_SOCKET") else {
        return;
    };
    let container = std::env::var("BEX_TEST_CONTAINER").expect("disposable container required");
    assert!(
        container.starts_with("bex-rust-")
            && socket.starts_with("/tmp/binlog-explorer-rust-mysql-")
    );
    let stage = PathBuf::from(&socket).parent().unwrap().to_path_buf();
    let opts = mysql::Opts::from(
        OptsBuilder::new()
            .socket(Some(socket))
            .user(Some("root"))
            .prefer_socket(true),
    );
    let mut conn = Conn::new(opts.clone()).expect("fixture connection");
    conn.query_drop("RESET MASTER").unwrap();
    conn.query_drop("CREATE DATABASE bex_source CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
        .unwrap();
    conn.query_drop("CREATE DATABASE bex_target CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci")
        .unwrap();
    let definition = "(id BIGINT UNSIGNED PRIMARY KEY,signed_value BIGINT NOT NULL,amount DECIMAL(30,9) NOT NULL,note VARCHAR(64) NOT NULL,payload VARBINARY(8) NOT NULL,moment TIMESTAMP(6) NOT NULL,day DATE NOT NULL,dt DATETIME(6) NOT NULL,duration TIME(6) NOT NULL,tiny FLOAT NOT NULL,doc JSON NOT NULL,choice ENUM('a','b') NOT NULL,flags SET('a','b') NOT NULL,y YEAR NOT NULL,bits BIT(8) NOT NULL) ENGINE=InnoDB";
    conn.query_drop(format!("CREATE TABLE bex_source.typed {definition}"))
        .unwrap();
    conn.query_drop(format!("CREATE TABLE bex_target.typed {definition}"))
        .unwrap();
    conn.query_drop("INSERT INTO bex_source.typed VALUES (18446744073709551615,-9223372036854775808,12345678901234567890.123456789,'雪',X'00ff','2026-11-09 01:00:00.123456','2026-11-09','2026-11-09 01:00:00.123456','-12:34:56.123456',0.1,'{\"x\":1}','b','a,b',2026,b'11111111')").unwrap();
    conn.query_drop("UPDATE bex_source.typed SET amount=12345678901234567891.123456789,note='updated' WHERE id=18446744073709551615").unwrap();
    conn.query_drop("FLUSH BINARY LOGS").unwrap();
    readable(&container);
    let temp = tempfile::tempdir().unwrap();
    let store = Store::open(&temp.path().join("index.db"), true).unwrap();
    let cancel = AtomicBool::new(false);
    let mut config = Config::default();
    config.normalize().unwrap();
    let pool = mysql::Pool::new(opts.clone()).unwrap();
    let scan_opts = ScanOptions {
        source: "native",
        clear: false,
        batch_rows: 1,
        batch_bytes: 1048576,
        history: None,
        mapping: &config.schema_mapping,
        cancelled: &cancel,
        mysql_options: None,
        mysql_pool: Some(&pool),
    };
    for path in parser::files(&stage).unwrap() {
        parser::scan_file(&path, &store, None, &scan_opts, |_| {}).unwrap();
    }
    let events = store
        .query(
            &Filter {
                source: "native".into(),
                schema: "bex_source".into(),
                table: "typed".into(),
                ..Default::default()
            },
            0,
        )
        .unwrap();
    assert_eq!(events.len(), 2);
    assert!(
        events
            .iter()
            .all(|e| e.metadata_status == "ordered" && e.origin == "live")
    );
    let row = binlog_explorer::rowdata::decode(&events[0].after, 2).unwrap();
    assert_eq!(row["id"].value, "18446744073709551615");
    assert_eq!(row["signed_value"].value, "-9223372036854775808");
    assert_eq!(row["amount"].value, "12345678901234567890.123456789");
    assert_eq!(row["bits"].value, "255");
    assert_eq!(row["choice"].value, "2");
    assert_eq!(row["flags"].value, "3");
    assert_eq!(row["y"].value, "2026");
    assert_eq!(row["duration"].value, "-12:34:56.123456");
    let mut options = Options::default();
    options
        .mapping
        .insert("bex_source".into(), "bex_target".into());
    let plan = Plan::prepare(&store, events.clone(), options.clone()).unwrap();
    let replay = executor::execute(&plan, opts.clone(), &cancel, |_| {});
    assert!(replay.error.is_none(), "{:?}", replay.error);
    assert_eq!(replay.report.applied, 2);
    assert!(replay.report.session_restored);
    let target: Option<(String, String)> = conn
        .query_first("SELECT CAST(amount AS CHAR),note FROM bex_target.typed")
        .unwrap();
    assert_eq!(
        target,
        Some(("12345678901234567891.123456789".into(), "updated".into()))
    );
    options.reverse = true;
    let reverse = Plan::prepare(&store, events, options).unwrap();
    let restored = executor::execute(&reverse, opts.clone(), &cancel, |_| {});
    assert!(restored.error.is_none(), "{:?}", restored.error);
    assert_eq!(restored.report.applied, 2);
    assert_eq!(
        conn.query_first::<i64, _>("SELECT COUNT(*) FROM bex_target.typed")
            .unwrap(),
        Some(0)
    );
    conn.query_drop(
        "CREATE TABLE bex_source.atomic_rows (id INT PRIMARY KEY,note INT NOT NULL) ENGINE=InnoDB",
    )
    .unwrap();
    conn.query_drop("CREATE TABLE bex_target.atomic_rows LIKE bex_source.atomic_rows")
        .unwrap();
    conn.query_drop("INSERT INTO bex_target.atomic_rows VALUES(2,999)")
        .unwrap();
    conn.query_drop("START TRANSACTION").unwrap();
    conn.query_drop("INSERT INTO bex_source.atomic_rows VALUES(1,10),(2,20)")
        .unwrap();
    conn.query_drop("COMMIT").unwrap();
    conn.query_drop("INSERT INTO bex_source.atomic_rows VALUES(3,30)")
        .unwrap();
    conn.query_drop("FLUSH BINARY LOGS").unwrap();
    readable(&container);
    for path in parser::files(&stage).unwrap() {
        parser::scan_file(&path, &store, None, &scan_opts, |_| {}).unwrap();
    }
    let events = store
        .query(
            &Filter {
                source: "native".into(),
                schema: "bex_source".into(),
                table: "atomic_rows".into(),
                ..Default::default()
            },
            0,
        )
        .unwrap();
    assert_eq!(events.len(), 3);
    let mut options = Options {
        continue_on_error: true,
        ..Default::default()
    };
    options
        .mapping
        .insert("bex_source".into(), "bex_target".into());
    let plan = Plan::prepare(&store, events, options).unwrap();
    let outcome = executor::execute(&plan, opts.clone(), &cancel, |_| {});
    assert!(outcome.error.is_some());
    assert_eq!(outcome.report.rolled_back, 1);
    assert_eq!(outcome.report.committed, 1);
    assert_eq!(outcome.report.applied, 1);
    let rows: Vec<(i64, i64)> = conn
        .query("SELECT id,note FROM bex_target.atomic_rows ORDER BY id")
        .unwrap();
    assert_eq!(rows, vec![(2, 999), (3, 30)]);
    let results = binlog_explorer::cli::event_results(&plan, &outcome.report);
    assert_eq!(
        results
            .iter()
            .filter(|e| e["status"] == "rolled_back")
            .count(),
        2
    );
    assert_eq!(
        results
            .iter()
            .filter(|e| e["status"] == "committed")
            .count(),
        1
    );

    // Real connection loss: neither an unknown ROLLBACK nor an unknown COMMIT
    // may continue to the second source transaction, even with continue enabled.
    for table in ["slow_rows", "uncertain_rows"] {
        conn.query_drop(format!(
            "CREATE TABLE bex_source.{table} (id INT PRIMARY KEY,note INT NOT NULL) ENGINE=InnoDB"
        ))
        .unwrap();
        conn.query_drop(format!(
            "CREATE TABLE bex_target.{table} LIKE bex_source.{table}"
        ))
        .unwrap();
        conn.query_drop(format!("INSERT INTO bex_source.{table} VALUES(1,10)"))
            .unwrap();
        conn.query_drop(format!("INSERT INTO bex_source.{table} VALUES(2,20)"))
            .unwrap();
    }
    conn.query_drop("CREATE TRIGGER bex_target.pause_insert BEFORE INSERT ON bex_target.slow_rows FOR EACH ROW DO SLEEP(3)").unwrap();
    conn.query_drop("FLUSH BINARY LOGS").unwrap();
    readable(&container);
    for path in parser::files(&stage).unwrap() {
        parser::scan_file(&path, &store, None, &scan_opts, |_| {}).unwrap();
    }
    let prepare = |table: &str| {
        let events = store
            .query(
                &Filter {
                    source: "native".into(),
                    schema: "bex_source".into(),
                    table: table.into(),
                    ..Default::default()
                },
                0,
            )
            .unwrap();
        assert_eq!(events.len(), 2);
        let mut options = Options {
            continue_on_error: true,
            ..Default::default()
        };
        options
            .mapping
            .insert("bex_source".into(), "bex_target".into());
        Plan::prepare(&store, events, options).unwrap()
    };
    let kill_options = opts.clone();
    let killer = std::thread::spawn(move || {
        let mut control = Conn::new(kill_options).unwrap();
        for _ in 0..50 {
            let id:Option<u64>=control.query_first("SELECT ID FROM information_schema.PROCESSLIST WHERE STATE='User sleep' AND ID<>CONNECTION_ID()").unwrap();
            if let Some(id) = id {
                control.query_drop(format!("KILL CONNECTION {id}")).unwrap();
                return true;
            }
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        false
    });
    let plan = prepare("slow_rows");
    let unknown = executor::execute(&plan, opts.clone(), &cancel, |_| {});
    assert!(killer.join().unwrap());
    assert_eq!(unknown.report.unknown, 1);
    assert_eq!(unknown.report.groups.len(), 1);
    assert_eq!(unknown.report.groups[0].reason, "rollback_outcome_unknown");
    assert_eq!(
        conn.query_first::<i64, _>("SELECT COUNT(*) FROM bex_target.slow_rows")
            .unwrap(),
        Some(0)
    );
    let proxy = temp.path().join("mysql-proxy.sock");
    let server = commit_proxy(proxy.clone(), stage.join("mysql.sock"));
    let proxy_options = mysql::Opts::from(
        OptsBuilder::new()
            .socket(Some(proxy.to_string_lossy().as_ref()))
            .user(Some("root"))
            .prefer_socket(true),
    );
    let plan = prepare("uncertain_rows");
    let unknown = executor::execute(&plan, proxy_options, &cancel, |_| {});
    server.join().unwrap();
    assert_eq!(unknown.report.unknown, 1);
    assert_eq!(unknown.report.groups.len(), 1);
    assert_eq!(unknown.report.groups[0].reason, "commit_outcome_unknown");
    // The backend committed, but the application never received its acknowledgement.
    assert_eq!(
        conn.query_first::<i64, _>("SELECT COUNT(*) FROM bex_target.uncertain_rows")
            .unwrap(),
        Some(1)
    );
}
#[cfg(unix)]
fn commit_proxy(front: PathBuf, backend: PathBuf) -> std::thread::JoinHandle<()> {
    use std::{
        io::{Read, Write},
        net::Shutdown,
        os::unix::net::{UnixListener, UnixStream},
        sync::{Arc, atomic::Ordering},
    };
    fn packet(stream: &mut UnixStream) -> std::io::Result<Vec<u8>> {
        let mut header = [0; 4];
        stream.read_exact(&mut header)?;
        let length =
            header[0] as usize | ((header[1] as usize) << 8) | ((header[2] as usize) << 16);
        let mut data = vec![0; length + 4];
        data[..4].copy_from_slice(&header);
        stream.read_exact(&mut data[4..])?;
        Ok(data)
    }
    let listener = UnixListener::bind(front).unwrap();
    std::thread::spawn(move || {
        let (mut client, _) = listener.accept().unwrap();
        let mut server = UnixStream::connect(backend).unwrap();
        let mut client_writer = client.try_clone().unwrap();
        let mut server_reader = server.try_clone().unwrap();
        let drop_commit = Arc::new(AtomicBool::new(false));
        let receive_drop = drop_commit.clone();
        let receive = std::thread::spawn(move || {
            while let Ok(data) = packet(&mut server_reader) {
                if receive_drop.load(Ordering::SeqCst) {
                    let _ = client_writer.shutdown(Shutdown::Both);
                    let _ = server_reader.shutdown(Shutdown::Both);
                    break;
                }
                if client_writer.write_all(&data).is_err() {
                    break;
                }
            }
        });
        while let Ok(data) = packet(&mut client) {
            if data.get(4) == Some(&3) && data.get(5..) == Some(b"COMMIT".as_slice()) {
                drop_commit.store(true, Ordering::SeqCst);
            }
            if server.write_all(&data).is_err() {
                break;
            }
        }
        let _ = server.shutdown(Shutdown::Both);
        let _ = client.shutdown(Shutdown::Both);
        receive.join().unwrap();
    })
}
fn readable(container: &str) {
    assert!(
        std::process::Command::new("docker")
            .args([
                "exec",
                container,
                "/bin/bash",
                "-c",
                "chmod a+r /stage2/binlog.[0-9]*"
            ])
            .status()
            .unwrap()
            .success()
    );
}
