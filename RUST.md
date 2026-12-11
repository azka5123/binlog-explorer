# Rust rewrite

Proyek sepenuhnya Rust dan dibangun sebagai **`binlog-explorer-rust`**. Source, dependency, test, skrip dan binary Go telah dihapus atas instruksi pengguna. SQLite v3 dan row encoding v2 tetap dipertahankan; tidak ada perubahan schema database.

## Build

Rust minimum 1.85. Dependency dikunci di `Cargo.lock`. Desktop memakai egui/eframe 0.31 dengan backend OpenGL serta dukungan X11/Wayland; build Linux memerlukan library pengembangan desktop yang sesuai. Linux X11 telah diuji dengan window native, refresh F5, pemilihan/detail event dan resize. Wayland hanya diverifikasi pada build; Windows/macOS belum diuji.

```bash
# CLI tanpa dependency tampilan
python3 scripts/run-limited.py --mb 1024 -- cargo build --locked --no-default-features

# CLI dan desktop native
python3 scripts/run-limited.py --mb 1024 -- cargo build --locked
./target/debug/binlog-explorer-rust --help
./target/debug/binlog-explorer-rust --config config.yaml gui
```

Cargo memakai satu job melalui `.cargo/config.toml`. Pengguna menyetujui batas **1 GiB khusus kompilasi** setelah pemantau menghentikan dependency decoder pada RSS 521,3 MiB dan dependency GUI pada 513,5 MiB. Executable pengujian, scan benchmark dan container fixture tetap memakai batas 512 MiB. Pengaturan GC dalam YAML Go tetap dibaca tetapi tidak mengontrol allocator Rust; GUI memiliki biaya memori terpisah.

## CLI dan desktop

Global flags tetap `--config`, `--index`, `--dsn`, dan `--source-id`. Command Rust: `scan`, `list`, `migrate`, `restore`, `recover`, dan `gui`. Gunakan `--help` pada setiap command untuk flag yang tersedia. `list --json` menyediakan output terstruktur tambahan.

```bash
./target/debug/binlog-explorer-rust --config config.yaml --index rust-index.db \
  --source-id server-utama scan ./binlog --metadata-file schema-history.json
./target/debug/binlog-explorer-rust --config config.yaml --index rust-index.db \
  --source-id server-utama list --page-size 50
./target/debug/binlog-explorer-rust --config config.yaml --index rust-index.db \
  --source-id server-utama list --event-id 42
```

Desktop menyediakan navigator sumber/schema/tabel, tab investigasi terpisah, grid berhalaman, detail before/after, form Scan, Restore/Recover, preview/export SQL, eksekusi terkonfirmasi, laporan hasil, serta Settings dengan password tersembunyi. Pekerjaan database berjalan pada worker terpisah dari thread UI; Escape/Cancel meminta pembatalan. Pilihan operasi desktop dibatasi 20.000 event dan budget input maksimum 64 MiB agar pengguna mempersempit cakupan sebelum planning. Tampilan nilai/SQL panjang dipotong, sementara core tetap memakai payload lengkap.

Preview/execution memakai planner transaksi dan preflight yang sama untuk CLI/GUI. Transaksi sumber harus committed lengkap dan supported; pilihan partial memerlukan flag atau checkbox eksplisit. Restore memakai urutan terbalik, recover urutan maju. Error grup menyebabkan rollback; continue hanya setelah rollback terkonfirmasi, sedangkan outcome COMMIT/ROLLBACK unknown menghentikan kelanjutan.

Desktop memakai command `gui`; command `tui` telah dihapus. Tampilan mengikuti pola kerja DBeaver untuk investigasi binlog, tanpa SQL editor umum, ER diagram atau driver database lain.

## Matriks transisi CLI

| Command / format | Rust dan transisi |
| --- | --- |
| Global | `--config config.yaml`, `--index`, `--dsn`, `--source-id`; index/source mengikuti config atau hash folder seperti Go |
| `scan FOLDER` | `--clear`, `--workers`, `--metadata-file`; workers tetap efektif satu untuk satu source; default batch 500 row / 4 MiB |
| `list` | Filter schema/table/action/from/to, PK/key bertipe, event-id; default limit 50, limit 0 unlimited; page-size 1–200 dan cursor eksklusif dengan limit/detail |
| `migrate` | Backup opsional dengan path baru; baca indeks legacy, migrasi eksplisit ke schema v3 |
| `restore` | Filter list, output/report, allow-partial-transactions, continue-on-error; dry-run default true; eksekusi melalui `--dry-run=false` |
| `recover` | `--from` wajib, to/schema/output/report opsional; eksekusi melalui `--execute`; pilihan partial/continue eksplisit |
| `gui` | Desktop native egui; `tui` tidak tersedia |
| Output | SQL dan hash checkpoint/snapshot diuji terhadap Go; teks terminal mengikuti format Rust, tambahan `list --json` tersedia. Kesetaraan byte seluruh report/error CLI belum diuji |
| Pembatalan | GUI Escape/Cancel meminta cancel kooperatif; Ctrl+C CLI menghentikan proses, SQLite mempertahankan batch committed dan melakukan rollback transaksi terbuka |

## Kontrak format dan batas decoder

| Area | Kontrak |
| --- | --- |
| Row | Read v1/v2; exact signed/unsigned integer dan DECIMAL sebagai string, NULL, charset/byte text, binary, JSON dan temporal; duplicate/unknown field dan trailing input ditolak |
| Snapshot | v1, semua field kolom wajib; canonical JSON memakai urutan struct, key map terurut, escaping HTML/Unicode dan base64 sesuai Go |
| Indeks | Baca v0–v3; indeks baru v3; upgrade explicit melalui `migrate` dengan backup non-overwrite |
| Urutan | Source → prefix → suffix numerik → physical event position → logical row index; batas rotasi bukan COMMIT |
| Pagination | Cursor terikat path index, version, filter dan ID high-water; ringkasan tanpa row image; 1–200 per halaman; detail maksimum 8 MiB |
| Scan | Satu worker efektif per source; batch row/byte; verifikasi hash prefix/header, FDE aktif, fixed-size snapshot, pending tail, append/retry dan atomic clear |
| Transaksi | GTID/anonymous GTID, BEGIN, XID, COMMIT, ROLLBACK dan state lintas file; identitas/hash state harus cocok dengan Go |
| Target | MySQL 5.7/8.0 ROW/FULL, InnoDB; preflight metadata/type/charset/key/generated column; strict SQL, warning dan affected rows |
| Unsupported | Compressed transaction, partial JSON, geometry/vector dan tagged GTID/MariaDB memerlukan dukungan tersendiri; tidak boleh diterima diam-diam |
| DSN | Konfigurasi YAML, URL MySQL, atau bentuk `user:password@tcp(host:port)/database`; parameter query DSN Go belum didukung |

Decoder `mysql_common` tidak otomatis memverifikasi CRC32 dan tidak menyediakan fallback signedness dari schema untuk jalur iterator row umum. Scanner melakukan verifikasi CRC32 sendiri dan decode value memakai tipe/metadata serta unsignedness yang telah divalidasi. Lookup MySQL dilakukan ketika row baru memerlukannya; scan unchanged atau replay prefix tidak memerlukan koneksi metadata.

## Validasi yang dapat diulang

Seluruh data parity berasal dari fixture sintetis. Jangan mengganti path fixture dengan indeks, config atau database pengguna.

```bash
python3 scripts/run-limited.py --mb 1024 -- cargo test --locked --no-run
python3 scripts/run-limited.py -- cargo test --locked -- --test-threads=1
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings

python3 scripts/run-limited.py --mb 1024 -- cargo bench --locked --no-default-features --bench scan_small_files --no-run
python3 scripts/run-limited.py -- cargo bench --locked --no-default-features --bench scan_small_files
bash scripts/test-rust-mysql.sh
```

Fixture sintetis tersedia di `tests/fixtures/rust`; test parity dan benchmark memakainya secara otomatis, tanpa toolchain Go. `BEX_RUST_FIXTURES` dapat mengoverride direktori fixture. Indeks output dibuat sementara dan sumber fixture tidak ditulis ulang. Nama `go-*` hanya menandai asal historis data pembanding.

Baseline Go sesi 11 Desember 2026: seluruh regression lulus (peak RSS process group 422,8 MiB). Tiga run fixture 20 file × 100 row menghasilkan median scan baru **112,0 ms**, unchanged **2,17 ms**, dan resume 100 row **5,91 ms** (peak RSS benchmark 274,6 MiB). Hasil sementara ini memakai fixture kecil dan cache yang tidak dibersihkan; berbeda dari pengukuran historis di `PLAN.md` dan tidak membuktikan performa pada 1.121 file pengguna.

Validasi Rust: 18 test core dan 1 test state desktop lulus, termasuk parity SQL/event/snapshot/checkpoint, Go → Rust → Go resume, stale writer, rollback/retry, legacy migration dan offline unchanged scan. Integrasi native pada MySQL 8.0 dan 5.7 lulus untuk decoding tipe presisi, replay/restore, session restoration, atomic rollback/continue, serta COMMIT/ROLLBACK unknown. Test MySQL dalam `cargo test` biasa tidak menjalankan server; gunakan `bash scripts/test-rust-mysql.sh` untuk integrasi disposable.

| Fixture sintetis `/tmp` (tmpfs) | Go median | Rust optimized median |
| --- | ---: | ---: |
| Scan baru, 20 × 100 row | 112,019 ms | 40,444 ms |
| Unchanged, 20 file | 2,173 ms | 0,779 ms |
| Resume, 100 row di file terakhir | 5,911 ms | 2,052 ms |

Masing-masing tiga pengulangan, batch 500 / 4 MiB, schema historis yang sama, source serial dan durability SQLite dipertahankan; cache OS tidak dibersihkan. Rust memakai satu CPU untuk benchmark dan profile bench optimized. Throughput Rust: scan baru 494,5 file/s dan 49.451 row/s; resume 48.724 row/s. RSS benchmark Rust 7,6 MiB. CPU seluruh executable benchmark 0,361 s user + 0,039 s system, termasuk setup di luar timer; allocation Rust belum diinstrumentasi. RSS Go yang dicatat mencakup `go test`/toolchain, sehingga tidak setara dengan RSS executable Rust saja.

Build CLI tanpa desktop dan CLI/desktop lulus; `cargo fmt --check` serta Clippy semua target dengan `-D warnings` lulus. Kompilasi dependency/test desktop mencapai 799,5 MiB dalam sesi ini; test lengkap dengan Cargo/rustdoc mencapai 278,3 MiB. Pemantau RSS sampling 50 ms; angka pada command sangat singkat dapat melewatkan puncak. Runtime GUI X11 pada indeks sintetis: window terlihat sekitar 0,21 s, idle sampel 74,1 MiB, peak group test GUI/alat screenshot 126,8 MiB. Angka tersebut bukan benchmark GUI pada indeks besar.

R4 masih memerlukan pengujian interaksi lengkap untuk event besar, concurrent refresh/append, loading/error dan operasi GUI saat target tidak tersedia. Sampel binlog pengguna tidak dibaca. Rust menjadi satu-satunya implementasi; gap decoder/DSN dan validasi GUI di atas tetap berlaku. Hasil dan checklist terperinci berada di `PLAN.md`.
