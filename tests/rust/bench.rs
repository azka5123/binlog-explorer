//! Same synthetic input as Go BenchmarkScanSmallFiles; setup is outside timing.
use binlog_explorer::{
    metadata::History,
    model::Mapping,
    parser::{self, ScanOptions},
    store::Store,
};
use std::{
    io::Write,
    path::{Path, PathBuf},
    sync::atomic::AtomicBool,
    time::Instant,
};
fn scan(store: &Store, paths: &[PathBuf], history: &History, want: usize, unchanged: bool) {
    let map = Mapping::new();
    let cancel = AtomicBool::new(false);
    let opts = ScanOptions {
        source: "bench",
        clear: false,
        batch_rows: 500,
        batch_bytes: 4 * 1048576,
        history: Some(history),
        mapping: &map,
        cancelled: &cancel,
        mysql_options: None,
        mysql_pool: None,
    };
    for path in paths {
        let r = parser::scan_file(path, store, None, &opts, |_| {}).unwrap();
        assert_eq!(r.added, want);
        assert_eq!(r.unchanged, unchanged);
        assert!(!r.pending);
    }
}
fn main() {
    let fixture = std::env::args()
        .skip(1)
        .find(|arg| !arg.starts_with('-'))
        .or_else(|| {
            std::env::var("BEX_RUST_FIXTURES")
                .ok()
                .map(|p| format!("{p}/bench"))
        })
        .unwrap_or_else(|| format!("{}/tests/fixtures/rust/bench", env!("CARGO_MANIFEST_DIR")));
    let fixture = Path::new(&fixture);
    let history = History::load(&fixture.join("history.json")).unwrap();
    let input = parser::files(&fixture.join("binlog")).unwrap();
    assert_eq!(input.len(), 20);
    let tail = std::fs::read(fixture.join("resume-tail.bin")).unwrap();
    for mode in ["new", "unchanged", "resume"] {
        let mut samples = Vec::new();
        for i in 0..3 {
            let temp = tempfile::tempdir().unwrap();
            let mut paths = Vec::new();
            for p in &input {
                let target = temp.path().join(p.file_name().unwrap());
                std::fs::copy(p, &target).unwrap();
                paths.push(target);
            }
            let store = Store::open(&temp.path().join("index.db"), true).unwrap();
            if mode != "new" {
                scan(&store, &paths, &history, 100, false);
            }
            if mode == "resume" {
                std::fs::OpenOptions::new()
                    .append(true)
                    .open(paths.last().unwrap())
                    .unwrap()
                    .write_all(&tail)
                    .unwrap();
            }
            let selected = if mode == "resume" {
                &paths[19..]
            } else {
                &paths[..]
            };
            let start = Instant::now();
            scan(
                &store,
                selected,
                &history,
                if mode == "unchanged" { 0 } else { 100 },
                mode == "unchanged",
            );
            let elapsed = start.elapsed().as_secs_f64();
            samples.push(elapsed);
            println!("{mode} run:{} ms:{:.3}", i + 1, elapsed * 1000.0);
        }
        samples.sort_by(f64::total_cmp);
        let seconds = samples[1];
        println!(
            "{mode} median_ms:{:.3} files_per_second:{:.1} new_rows_per_second:{:.1}",
            seconds * 1000.0,
            if mode == "resume" { 1.0 } else { 20.0 } / seconds,
            if mode == "unchanged" {
                0.0
            } else if mode == "resume" {
                100.0
            } else {
                2000.0
            } / seconds
        );
    }
}
