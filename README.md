# binlog-explorer

Tool untuk mem-parse, mengindeks, dan memulihkan event dari MySQL binary log (binlog). Implementasi sepenuhnya **Rust**, dengan **CLI** untuk scripting/automasi dan **desktop egui** dengan navigator, tab investigasi dan grid event. Panduan build dan batas dukungan tersedia di [RUST.md](RUST.md).

Panduan teknis tersedia di [docs/](docs/): [scan incremental](docs/incremental-scan.md), [format row](docs/row-format.md), [metadata schema](docs/schema-metadata.md), [transaksi](docs/transactions.md), dan [investigasi event](docs/investigation.md).

---

## Fitur

- **Scan** — baca file binlog dari folder, ekstrak event INSERT/UPDATE/DELETE, simpan ke indeks SQLite
- **List** — filter schema/tabel/aksi/waktu/PK, pagination, detail before/after, dan preview restore event terpilih
- **Restore** — *undo* perubahan spesifik: balikkan INSERT→DELETE, DELETE→INSERT, UPDATE→nilai sebelumnya
- **Recover** — *replay* ulang event dari titik waktu tertentu ke DB (untuk pemulihan setelah crash/data loss)
- **Settings** — konfigurasi koneksi MySQL dan SQLite langsung dari GUI, disimpan ke `config.yaml`
- **Migrate** — upgrade indeks SQLite ke v3 secara eksplisit, dengan backup sebelum perubahan schema
- Urutan recover berdasarkan nomor file, posisi event, dan baris; restore menggunakan urutan terbalik
- Identitas sumber binlog dan filter `--source-id` untuk memisahkan riwayat dari server/folder berbeda
- Row v2 menjaga presisi BIGINT/DECIMAL, NULL, charset teks, dan byte binary; generator SQL bersama untuk CLI/GUI
- Scan berurutan per sumber untuk menjaga state transaksi lintas file
- Scan incremental dengan checkpoint: file aktif yang bertambah hanya menambah event baru, retry tanpa duplikasi
- Laporan hasil per transaksi/event, termasuk rollback dan konflik saat recover/restore

---

## Struktur Project

```text
.
├── Cargo.toml / Cargo.lock # Package Rust dan dependency terkunci
├── src/                    # Core, CLI dan desktop egui
│   ├── main.rs / lib.rs
│   ├── cli.rs / desktop.rs
│   ├── parser.rs / metadata.rs / rowdata.rs
│   ├── store.rs / writer.rs / transactions.rs
│   ├── operations.rs / sqlgen.rs / executor.rs
│   └── schema/ / sql/      # SQLite v0–v3 dan template export
├── config.yaml.example     # Template konfigurasi
├── tests/rust/             # Core, integrasi MySQL dan benchmark
├── tests/fixtures/rust/     # Fixture sintetis siap pakai
├── scripts/                # Pemantau RSS dan test MySQL disposable
├── docs/                   # Panduan teknis
└── PLAN.md                 # Plan dan catatan hasil
```

---

## Requirement

- Rust **1.85 atau lebih baru**; Linux desktop memerlukan library X11/Wayland dan OpenGL yang sesuai
- MySQL 5.7 / 8.x (dengan `binlog_format = ROW` dan `binlog_row_image = FULL`)
- Akses baca ke file binlog (biasanya di `/var/lib/mysql/`)
- Koneksi MySQL untuk lookup metadata saat scan live dan preflight/eksekusi target; snapshot historis dapat dipakai untuk scan tanpa lookup live
- Target execute memakai tabel **InnoDB** dan akun dengan akses baca metadata/data serta izin INSERT/UPDATE/DELETE yang diperlukan

### Aktifkan ROW binlog di MySQL

```ini
# my.cnf / my.ini
[mysqld]
server_id        = 1
binlog_format     = ROW
binlog_row_image  = FULL
log_bin           = /var/lib/mysql/mysql-bin
```

Gunakan server ID unik jika server ikut replikasi. Terapkan konfigurasi sesuai prosedur server; pengaturan ini berlaku untuk binlog yang dibuat sesudahnya dan tidak mengubah row image pada file lama. Integrasi proyek telah diuji pada MySQL 8.0.46 dan 5.7.44-log.

---

## Instalasi

Build dari checkout terbaru repository:

```bash
cargo build --locked
./target/debug/binlog-explorer-rust --help
./target/debug/binlog-explorer-rust --config config.yaml gui
```

Untuk CLI tanpa desktop: `cargo build --locked --no-default-features`. Cargo memakai satu job. Build pertama memerlukan download dependency bila cache belum tersedia; tambahkan `--offline` bila sudah cached. Pada mesin terbatas, gunakan `python3 scripts/run-limited.py --mb 1024 -- cargo build --locked`. Runtime test memakai batas 512 MiB terpisah.

Versi penyimpanan saat ini adalah **SQLite v3** dan **row encoding v2**. Angka tersebut merupakan versi format data, bukan nomor rilis binary.

---

## Konfigurasi

Buat atau sesuaikan `config.yaml` di **direktori kerja tempat perintah dijalankan**. Contoh berikut memakai schema sumber `singkil` dan schema target `sik_singkil2`; ganti koneksi sesuai lingkungan Anda:

Untuk instalasi baru, salin template lalu edit nilainya. Jika config lokal sudah ada, tambahkan parameter yang diperlukan ke file tersebut.

```bash
cp config.yaml.example config.yaml
```

```yaml
mysql:
  host: 127.0.0.1
  port: 3306
  user: binlog_user
  password: "ganti_password"
  database: sik_singkil2

schema_mapping:
  singkil: sik_singkil2   # binlog_schema: target_db_schema

sqlite:
  path: binlog-v3.db

# Opsional: file snapshot historis; kosong memakai lookup metadata live
metadata_file: ""

scan:
  workers: 1
  batch_rows: 500
  batch_bytes_mb: 4

resources:
  max_memory_mb: 96
  max_procs: 1
  gc_percent: 30
```

### Pengaturan worker dan memori

| Parameter | Default | Keterangan |
| --- | --- | --- |
| `scan.workers` | `1` | Jumlah yang diminta; worker efektif tetap satu untuk urutan transaksi lintas file |
| `scan.batch_rows` | `500` | Batas perubahan row/marker per batch; minimum 1 |
| `scan.batch_bytes_mb` | `4` | Batas perkiraan payload batch dalam MiB, 1–64 |
| `resources.max_memory_mb` | `96` | Budget input planning desktop, minimum 16 MiB; maksimum efektif 64 MiB, bukan batas RSS |
| `resources.max_procs` | `1` | Field kompatibilitas konfigurasi lama; scan tetap serial |
| `resources.gc_percent` | `30` | Field kompatibilitas konfigurasi lama; tidak mengontrol allocator Rust |

Field yang tidak ditulis atau bernilai `0` memakai default di atas, sehingga config lama tetap dapat dibaca. Nilai negatif dan ukuran yang tidak valid ditolak sebelum membuka indeks. CLI `scan --workers` mengoverride `scan.workers`; CLI/GUI menampilkan jumlah yang diminta dan jumlah efektif. Satu binary event tidak dipecah dan dapat melebihi batas batch.

Rust tidak memiliki GC. `max_procs` dan `gc_percent` tetap dapat dibaca untuk kompatibilitas config lama. `max_memory_mb` membatasi budget input planning desktop; memori proses, SQLite, event besar dan tampilan dapat lebih tinggi. Gunakan pemantau RSS untuk batas executable, dan jalankan ulang aplikasi setelah mengubah config.

`mysql` dipakai untuk lookup metadata live saat scan dan sebagai target restore/recover. Bila sumber dan target berada di server berbeda, pilih file config/DSN yang sesuai untuk masing-masing perintah. List, preview dan export membaca indeks tanpa koneksi target.

**`schema_mapping`** digunakan ketika nama schema di binlog berbeda dengan nama database target saat restore/recover. Contoh: binlog mencatat schema `singkil`, tapi Anda ingin restore ke database `sik_singkil2`.

Path config default adalah `config.yaml` di direktori kerja. Override dengan flag `--config`:

```bash
./target/debug/binlog-explorer-rust --config /etc/binlog-explorer/config.yaml scan /var/lib/mysql
```

---

## Penggunaan CLI

### Mulai dari indeks baru

Setelah menyesuaikan config, gunakan Source ID yang konsisten:

```bash
./target/debug/binlog-explorer-rust --index binlog-v3.db --source-id server-utama scan ./binlog
./target/debug/binlog-explorer-rust --index binlog-v3.db --source-id server-utama list --page-size 50
./target/debug/binlog-explorer-rust --index binlog-v3.db --source-id server-utama list --event-id 42
./target/debug/binlog-explorer-rust --source-id server-utama tui
```

Ganti `./binlog` dengan folder sumber dan `42` dengan ID dari hasil list. Indeks baru langsung memakai v3. Untuk indeks lama, baca bagian migrasi; migrasi sendiri tidak mengisi metadata/batas transaksi yang tidak pernah tercatat.

### Global Flags

| Flag | Default | Keterangan |
|------|---------|------------|
| `--config` | `config.yaml` | Path ke file konfigurasi |
| `--index` | *(dari config)* | Override path SQLite index |
| `--dsn` | *(dari config)* | Override MySQL DSN secara langsung |
| `--source-id` | *(scan: hash folder; query: semua)* | Identitas stream binlog; dipakai juga sebagai nilai awal field Source ID di TUI |

`--index`/`--dsn` berlaku pada operasi CLI; TUI membaca nilainya dari config. File config tetap harus tersedia meskipun override CLI digunakan. Gunakan `./target/debug/binlog-explorer-rust <perintah> --help` untuk memeriksa flag suatu subcommand.

---

### `migrate` — Upgrade indeks ke SQLite v3

Indeks baru langsung memakai schema SQLite v3. Membuka indeks v0/v1/v2 tidak mengubah schema. List tetap dapat membaca indeks lama; scan baru meminta migrasi eksplisit:

```bash
./target/debug/binlog-explorer-rust --index binlog.db migrate
./target/debug/binlog-explorer-rust --index binlog.db migrate --backup binlog.before-v3.db
```

Migrasi mempertahankan data, ID event, snapshot dan checkpoint lama; menambahkan tiga tabel transaksi sumber, keanggotaan event dan checkpoint state. Upgrade v0/v1 juga menambahkan identitas urutan, checkpoint dan snapshot metadata schema. Event lama dengan urutan lengkap tetap dapat preview SQL lama, tetapi **execute memerlukan batas transaksi dari scan baru**; migrasi tidak menebak BEGIN/COMMIT. Backup default bernama `<index>.pre-v3.<timestamp>.db`; file backup yang sudah ada tidak ditimpa. Backup dibuat melalui SQLite `VACUUM INTO` agar mencakup data committed di WAL. Jalankan migrasi ketika proses lain tidak sedang menulis indeks.

Metadata urutan yang tidak tersedia pada event lama tidak dapat diisi lewat migrasi. **List tetap tersedia; event tanpa metadata urutan tetap ditolak untuk operasi restore/recover.** Scan ulang ke indeks baru untuk operasi tersebut:

```bash
./target/debug/binlog-explorer-rust --index binlog-v3.db --source-id server-utama scan /path/to/binlogs
./target/debug/binlog-explorer-rust --index binlog-v3.db --source-id server-utama list
```

Indeks lama tetap tersedia untuk melihat ID lama. Scan ulang menghasilkan ID baru. Binary lama tidak didukung untuk menulis indeks v3; gunakan backup sebelum migrasi jika perlu kembali ke versi aplikasi lama.

---

### `scan` — Indeks file binlog

```bash
./target/debug/binlog-explorer-rust scan /var/lib/mysql
./target/debug/binlog-explorer-rust --index binlog-v3.db scan /var/lib/mysql # indeks baru untuk batas transaksi
./target/debug/binlog-explorer-rust scan /var/lib/mysql --workers 1       # urutan sumber serial
./target/debug/binlog-explorer-rust scan /var/lib/mysql --source-id server-utama
# Snapshot historis yang sesuai schema sumber dan rentang binlog
./target/debug/binlog-explorer-rust --source-id server-utama scan ./binlog --metadata-file schema-history.json
# Nonaktifkan metadata_file dari config untuk satu scan
./target/debug/binlog-explorer-rust --source-id server-utama scan ./binlog --metadata-file ""
```

| Flag | Default | Keterangan |
|------|---------|------------|
| `--clear` | `false` | Bangun ulang event/checkpoint tiap file; kegagalan mempertahankan data lama |
| `--workers` | *(dari `scan.workers` config)* | Override jumlah worker yang diminta; worker efektif tetap satu |
| `--metadata-file` | *(dari `metadata_file` config)* | JSON snapshot historis, wajib mencakup setiap row baru saat diberikan |

Tool memproses `mysql-bin.<angka>` atau `binlog.<angka>`; file `.index` dilewati. Jumlah worker minimal 1; nilai lebih besar tetap memakai satu worker untuk menjaga state transaksi lintas file. File diurutkan menurut suffix angka, dan scan berhenti memproses file berikutnya setelah kegagalan atau tail pending. Source ID default adalah hash path folder canonical, sehingga symlink ke folder yang sama mempunyai identitas sama. Gunakan `--source-id` yang sama jika memindahkan file dari riwayat binlog yang sama ke folder lain.

Scan memverifikasi hash prefix yang sudah diindeks, lalu melanjutkan file yang bertambah dari checkpoint event lengkap. Event dan checkpoint setiap batch disimpan atomik; retry tidak menggandakan event dan mempertahankan ID lama. File tanpa perubahan dilaporkan `unchanged`. Scan memakai ukuran snapshot awal, sehingga tambahan selama proses diambil pada scan berikutnya.

Trailing header/body yang belum lengkap dilaporkan `pending trailing event`; checkpoint berhenti sebelum tail itu dan scan berikutnya melanjutkannya. Checksum gagal, ukuran event invalid, atau perubahan prefix menghasilkan error. File diganti/terpotong memerlukan tindak lanjut eksplisit. Flag FDE `BINLOG_IN_USE` dinormalisasi agar penutupan/rotasi file aktif tetap dapat di-resume.

`--clear` mempublikasikan seluruh penggantian satu file dalam satu transaksi setelah parsing/verifikasi berhasil. Error atau tail belum lengkap menjaga data/checkpoint lama; transaksi dapat menahan writer indeks lebih lama. Clear ditolak jika merusak transaksi lintas file atau checkpoint file setelahnya. File lama tanpa checkpoint transaksi memerlukan indeks baru, atau clear hanya pada file terakhir yang aman; migrasi tidak mengisi state transaksi dari event lama.

Batch default adalah 500 perubahan baris atau sekitar 4 MiB payload, dapat diatur melalui `scan.batch_rows` dan `scan.batch_bytes_mb` pada config; satu binary event tidak dipecah. Verifikasi hash dan konteks parser masih membaca ulang prefix lama. Perilaku, biaya I/O, dan batasan dijelaskan di [docs/incremental-scan.md](docs/incremental-scan.md).

Scan memerlukan metadata nama, tipe, signedness, dan charset kolom yang cocok dengan binlog. Metadata tidak tersedia atau row image tidak lengkap menghasilkan error; kolom tidak ditebak sebagai `col_N`. Scan baru menulis row encoding v2 dan snapshot decoding pada schema SQLite v3 beserta relasi/state transaksi. Indeks baru dianjurkan untuk file yang telah diproses versi sebelumnya.

---

### `list` — Lihat event dari indeks

```bash
./target/debug/binlog-explorer-rust list
./target/debug/binlog-explorer-rust list --schema singkil --table users
./target/debug/binlog-explorer-rust list --action DELETE --from "2026-11-10 08:00:00" --to "2026-11-10 09:00:00"
./target/debug/binlog-explorer-rust list --limit 100
./target/debug/binlog-explorer-rust --source-id server-utama list --table users --pk 42 --page-size 50
./target/debug/binlog-explorer-rust --source-id server-utama list --table users --pk 42 --page-size 50 --cursor '<Next cursor>'
./target/debug/binlog-explorer-rust --source-id server-utama list --event-id 42
```

| Flag | Keterangan |
|------|------------|
| `--schema` | Filter berdasarkan nama schema |
| `--table` | Filter berdasarkan nama tabel |
| `--action` | Filter: `INSERT`, `UPDATE`, atau `DELETE` |
| `--from` | Timestamp awal (`2006-01-02 15:04:05`) |
| `--to` | Timestamp akhir |
| `--limit` | Jumlah maksimum event (default: 50, `0` = unlimited) |
| `--pk` | Nilai persis PK satu kolom yang tercatat, cocok pada before atau after |
| `--key` | JSON key lengkap bertipe, termasuk seluruh kolom composite PK |
| `--page-size` | Ringkasan per halaman, 1–200; default `0` memakai list biasa |
| `--cursor` | `Next cursor` untuk lanjut, atau `Page cursor` untuk membaca ulang halaman |
| `--event-id` | Detail satu ID, dapat dibatasi dengan `--source-id` |

Filter key memerlukan snapshot/key yang tercatat saat scan; PK tidak ditebak dari nama `id` atau label tampilan. `--pk` dan `--key` tidak dapat digabung. Contoh composite key:

```bash
./target/debug/binlog-explorer-rust list --table items --page-size 50 --key '{"code":{"type":"unsigned","value":"18446744073709551615"},"part":{"type":"text","value":"B","charset":"utf8mb4"}}'
```

Nama tabel, waktu dan nilai key pada tutorial adalah contoh; sesuaikan dengan indeks Anda. `--pk 42` adalah nilai primary key baris sumber, sedangkan `--event-id 42` adalah ID event SQLite. Key JSON harus mencakup seluruh kolom PK; input dibatasi 16 KiB. Untuk PK teks kosong, gunakan JSON bertipe karena scalar kosong berarti tanpa filter.

Seluruh key harus cocok pada satu image before atau after, termasuk tipe dan charset. Detail `--event-id` menampilkan JSON key yang dapat disalin ke `--key`, kedua row image, kolom berubah, serta status/GTID transaksi. Detail memakai ID/source saja; hapus filter rentang/key dan flag limit/page.

Pagination mengikuti urutan sumber/file/posisi/baris dan membekukan batas ID pada halaman pertama. Gunakan filter yang sama saat melanjutkan cursor; event baru muncul saat mulai lagi tanpa cursor. Cursor bukan snapshot persisten: setelah clear atau penggantian indeks, mulai ulang. Paged mode memuat ringkasan saja dan tidak dapat digabung dengan `--limit`; list biasa tetap kompatibel, tetapi `--limit 0` memuat semua row ke memori. Detail dibatasi total row image 8 MiB. Panduan lengkap: [investigasi event](docs/investigation.md).

---

### `restore` — Undo perubahan (revert)

Menghasilkan SQL kebalikan dari event: INSERT dibalik menjadi DELETE, DELETE menjadi INSERT, UPDATE dikembalikan ke nilai `before`.

Undo mengikuti urutan file → posisi event → baris secara terbalik. Rangkaian `A → B → C` dibalik menjadi `C → B → A`. Preview, export, dan execute memakai pasangan SQL/event yang sama. Pemilihan yang mencakup beberapa sumber atau prefix binlog yang tidak konsisten ditolak; pilih sumber dengan `--source-id`.

```bash
# Preview undo pada rentang yang dipilih
./target/debug/binlog-explorer-rust --source-id server-utama restore --from "2026-11-10 08:00:00" --to "2026-11-10 08:30:00"

# Export SQL transaksi tanpa eksekusi
./target/debug/binlog-explorer-rust --source-id server-utama restore --from "2026-11-10 08:00:00" --to "2026-11-10 08:30:00" --output revert.sql

# Preview satu event; partial dipilih secara eksplisit
./target/debug/binlog-explorer-rust --source-id server-utama restore --event-id 42 --allow-partial-transactions

# Execute pilihan yang sama: tampilkan SQL, lalu konfirmasi y/N
./target/debug/binlog-explorer-rust --source-id server-utama restore --event-id 42 --allow-partial-transactions --dry-run=false --report restore-report.json
```

Default menolak filter yang memotong transaksi sumber, termasuk satu event dari transaksi berisi beberapa row. Perluas filter untuk memilih seluruh transaksi atau gunakan `--allow-partial-transactions` setelah meninjau subset yang diperlukan. Opsi partial hanya berlaku pada transaksi committed lengkap. `--event-id` memilih ID langsung dan mengabaikan filter schema/tabel/aksi/waktu; gunakan ID dan Source ID saja pada mode itu.

| Flag | Default | Keterangan |
| --- | --- | --- |
| `--dry-run` | `true` | Preview; `false` meminta konfirmasi sebelum execute |
| `--event-id` | `0` | Pilih satu ID event dari indeks |
| `--schema` / `--table` | *(semua)* | Filter nama schema sumber/tabel |
| `--action` | *(semua)* | INSERT, UPDATE, DELETE |
| `--from` / `--to` | *(tanpa batas)* | Rentang waktu |
| `--output` | *(kosong)* | Export SQL; ketika diisi, restore tidak execute |

Flag partial, continue dan report dijelaskan pada tabel bersama di bawah.

---

### `recover` — Replay ulang event (forward recovery)

Digunakan untuk memulihkan data setelah crash: replay ulang semua event dari titik waktu tertentu ke DB target.

Replay mengikuti nomor file → posisi event → baris secara maju, tanpa menggunakan ID SQLite atau timestamp sebagai urutan sumber. Pilih satu sumber dengan `--source-id` jika indeks memuat beberapa riwayat. Execute menggunakan satu koneksi target dan satu transaksi InnoDB per transaksi sumber yang committed. Filter terpotong ditolak secara default; undo membalik transaksi beserta ordinal row.

```bash
# Preview SQL dan pilihan interaktif Execute / Save SQL / Cancel
./target/debug/binlog-explorer-rust --source-id server-utama recover --from "2026-11-10 02:00:00" --to "2026-11-10 08:30:00"

# Export SQL transaksi tanpa eksekusi
./target/debug/binlog-explorer-rust --source-id server-utama recover --from "2026-11-10 02:00:00" --to "2026-11-10 08:30:00" --output recovery.sql

# Execute tanpa prompt konfirmasi, dengan laporan JSON
./target/debug/binlog-explorer-rust --source-id server-utama recover --from "2026-11-10 02:00:00" --to "2026-11-10 08:30:00" --execute --report recovery-report.json

# Subset schema sumber, diizinkan secara eksplisit jika memotong transaksi
./target/debug/binlog-explorer-rust --source-id server-utama recover --from "2026-11-10 02:00:00" --to "2026-11-10 08:30:00" --schema singkil --allow-partial-transactions --output recovery-singkil.sql
```

Rentang waktu dan filter schema juga bisa memotong transaksi; default menolaknya. Preview/export memakai pemeriksaan kelengkapan yang sama untuk event dengan metadata transaksi. Pilih batas waktu yang mencakup transaksi lengkap, atau nyatakan partial secara eksplisit. `recover --execute` mulai menjalankan pilihan tanpa prompt tambahan; gunakan preview atau export terlebih dahulu untuk meninjau cakupan.

| Flag | Default | Keterangan |
| --- | --- | --- |
| `--from` | *(wajib)* | Timestamp awal recovery |
| `--to` | *(tanpa batas akhir)* | Timestamp akhir |
| `--execute` | `false` | Jalankan langsung tanpa prompt tambahan |
| `--output` | *(kosong)* | Export SQL tanpa execute jika `--execute` tidak aktif |
| `--schema` | *(semua)* | Filter schema sumber; tidak tersedia filter table/action pada recover |

Gunakan `--execute` atau `--output` sesuai tujuan. Bila keduanya diisi, recover mendahulukan execute.

### Flag transaksi bersama untuk `restore` dan `recover`

| Flag | Default | Keterangan |
| --- | --- | --- |
| `--allow-partial-transactions` | `false` | Izinkan subset dari transaksi sumber committed lengkap |
| `--continue-on-error` | `false` | Lanjut ke transaksi berikutnya setelah rollback terkonfirmasi |
| `--report` | *(kosong)* | Tulis laporan execute JSON berisi `summary` dan `events` |

Duplicate key, warning dan affected rows selain satu menyebabkan rollback grup; default berhenti. Transaksi sebelumnya yang sudah commit tetap tersimpan. `--continue-on-error` tidak melewati hasil COMMIT/ROLLBACK yang unknown. Laporan JSON menggantikan tutorial skip log lama untuk jalur execute terbaru; report hanya dibuat saat execute dan path yang sama akan ditimpa.

Restore/recover memuat seluruh event yang lolos filter untuk planning. Untuk menjaga RAM, mulai investigasi dengan list berhalaman lalu pilih cakupan pemulihan seperlunya; jangan memakai rentang sangat luas sebelum mengetahui jumlah event.

---

### `gui` — Desktop interaktif

```bash
./target/debug/binlog-explorer-rust --config config.yaml --source-id server-utama gui
```

Gunakan **Open index**, lalu navigator source/schema/table untuk membuka tab investigasi. Grid menyediakan filter, pagination, refresh **F5** dan pemilihan event; panel detail menampilkan before/after, perubahan kolom, tipe/charset, key, snapshot dan status transaksi.

Tab **Scan** menyediakan folder, metadata historis, batch, progress/cancel dan hasil per file. **Restore/Recover** menyediakan planning, preview/export SQL, konfirmasi execute dan report. **Settings** menyimpan config dengan password tersembunyi. Query/scan/execute berjalan di worker; **Escape/Cancel** meminta pembatalan. TUI tidak tersedia.

---

## Cara Kerja

```text
File binlog berurutan per Source ID
    ↓
parser::scan_file()
    Verifikasi snapshot/hash dan checkpoint
    Pulihkan konteks decoder dan state transaksi
    RowsEvent.Table → metadata live atau snapshot historis
    Encode row v2, typed key dan ordinal transaksi
    ↓
writer::FileWriter::write()
    Simpan batch event + snapshot + relasi/state transaksi + checkpoint atomik
    ↓
List: Store::page() → Store::detail() → detail/preview terpilih
Restore/recover: planner transaksi → preview/export atau executor target
    ↓
Executor: preflight + satu koneksi + transaksi InnoDB per grup sumber
    Commit / rollback → laporan per transaksi dan event
```

### Schema Mapping

Binlog mencatat nama schema **asli** di server sumber. Jika nama database di server tujuan berbeda, gunakan `schema_mapping` di config:

```yaml
schema_mapping:
  nama_di_binlog: nama_di_db_tujuan
```

Mapping ini diterapkan saat query kolom ke `information_schema` (saat scan) dan saat generate SQL restore/recover.

`mysql.database` menentukan database default koneksi, tetapi lookup metadata memakai nama schema dari binlog atau hasil mapping. Jika binlog mencatat `singkil` sementara tabel berada di `sik_singkil2`, isi mapping `singkil: sik_singkil2`. Pesan `no visible column metadata` berarti tabel/kolom tidak terlihat pada schema yang dicari; periksa mapping, keberadaan tabel, dan hak akses metadata.

Scan mengambil primary key sebenarnya dalam urutan deklarasi, termasuk composite key. Tabel tanpa PK memiliki label key kosong; label bukan dasar WHERE. Metadata decoding diperbarui ketika table map berubah dan cache dibatasi 256 entri per parser. Nama/jumlah/tipe, precision temporal/decimal/bit, serta signedness/key FULL yang bertentangan ditolak. Lookup live tetap berstatus `ordered`: MySQL 5.7/MINIMAL tidak cukup untuk membuktikan nama schema historis.

Sebelum execute pada CLI/GUI, preflight memeriksa seluruh pilihan terhadap target hasil mapping: kolom lengkap, kompatibilitas tipe nilai/charset, NULL/key, dan generated column. Kegagalan menghentikan operasi sebelum statement pertama. Generated column belum didukung untuk execute. Untuk event dengan snapshot, preflight juga membandingkan definisi lengkap, urutan kolom/PK, collation dan flag nullable dengan snapshot decoding. Snapshot lookup live tetap tidak membuktikan schema sumber historis. Scan `--metadata-file schema-history.json --source-id server-utama` memakai metadata yang diberikan pengguna, memeriksa rentang dan fingerprint table map, serta menandai event `verified`. Opsi setara di GUI adalah `metadata_file: schema-history.json` pada config. Format, batas ukuran, dan contoh tersedia di [metadata schema](docs/schema-metadata.md). Preflight dan DML memakai satu koneksi; perubahan DDL target bersamaan tetap perlu dihindari karena definisi dapat berubah setelah preflight. Preview/export tetap tersedia tanpa koneksi metadata target, sehingga SQL export perlu diverifikasi sebelum dijalankan di luar aplikasi.

### Ketepatan nilai dan SQL

Restore/recover memakai generator yang sama pada CLI/GUI, dengan urutan kolom deterministik dan identifier yang di-escape. Predicate NULL memakai `IS NULL`. BIGINT dan DECIMAL tidak melewati pembulatan `float64`; teks dan binary menggunakan hex literal, sehingga kutip/backslash dan byte asli tetap terjaga pada `NO_BACKSLASH_ESCAPES`. TIMESTAMP disimpan sebagai epoch UTC untuk menghasilkan instant yang sama pada timezone sesi target berbeda.

JSON row lama tetap dapat dibaca, tetapi presisi/byte yang sudah hilang pada scan lama membutuhkan scan ulang binlog asli. Metadata historis diberikan melalui snapshot berentang; lookup live tidak membuktikan struktur historis. Eksekusi berdasarkan transaksi asli tersedia untuk event hasil scan v3 dengan batas committed lengkap. Kontrak format dan batasan tersedia di [docs/row-format.md](docs/row-format.md).

### Transaksi sumber dan eksekusi

Scan menyimpan BEGIN/GTID/XID/COMMIT/ROLLBACK, ordinal logis dan state lintas file dalam SQLite v3. CLI/GUI memakai planner bersama yang memeriksa seluruh anggota transaksi, termasuk yang tidak lolos filter. Unknown/open/rolled_back/incomplete, DDL/XA/compressed dan target selain InnoDB ditolak untuk execute. EOF/ROTATE bukan COMMIT.

```bash
./target/debug/binlog-explorer-rust --index binlog-v3.db --source-id server-utama scan /path/to/binlogs
./target/debug/binlog-explorer-rust --index binlog-v3.db --source-id server-utama recover --from 2026-11-09 --output replay.sql
./target/debug/binlog-explorer-rust --index binlog-v3.db --source-id server-utama recover --from 2026-11-09 --execute --report recovery-report.json
./target/debug/binlog-explorer-rust --index binlog-v3.db --source-id server-utama restore --event-id 42 --allow-partial-transactions
```

`--allow-partial-transactions` mengizinkan subset hanya dari transaksi sumber committed lengkap. `--continue-on-error` melanjutkan ke transaksi berikutnya setelah rollback berhasil; hasil COMMIT/ROLLBACK unknown selalu menghentikan proses. Duplicate, warning, gagal membaca affected count, dan affected count selain satu membatalkan grup. Matching post-state hanya observasi kondisi row, bukan bukti seluruh transaksi/GTID telah diterapkan. Keberhasilan dihitung setelah COMMIT; `--report` menyimpan status per grup dan ID event gagal tanpa pesan error DB mentah.

GUI menyediakan checkbox partial/continue dan preview sebelum konfirmasi Execute. Escape/Cancel meminta pembatalan; executor menunggu rollback dan pemulihan session.

SQL export transaksi memuat START TRANSACTION/COMMIT, sumber/target, jumlah row asli/terpilih, partial flag dan pemulihan session. SQL strict tidak memakai INSERT IGNORE; FK checks tetap aktif. Client SQL luar aplikasi mengendalikan berhenti pada error dan tidak memeriksa warning/affected count seperti executor. Efek trigger/eksternal dan engine sumber historis tidak dibuktikan otomatis. Jalur preview lama tetap tersedia untuk event tanpa relasi transaksi, dengan label legacy dan tanpa jaminan atomicity. Kontrak lengkap: [transaksi sumber](docs/transactions.md).

---

## Format waktu

CLI/GUI menerima tanggal dan jam dalam timezone lokal sistem. Batas From/To bersifat inklusif; From tidak boleh sesudah To. Contoh format:

```text
2026-11-10 08:00:00
2026-11-10 08:00
2026-11-10
```

Tanggal tanpa jam berarti pukul 00:00:00. Pastikan rentang yang dipilih mencakup transaksi sumber lengkap bila akan execute.

## Pengujian

```bash
# Kompilasi terpisah dari runtime test
python3 scripts/run-limited.py --mb 1024 -- cargo test --locked --no-run
python3 scripts/run-limited.py -- cargo test --locked -- --test-threads=1
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings

# Fixture benchmark tersedia di repository; tanpa koneksi MySQL
python3 scripts/run-limited.py --mb 1024 -- cargo bench --locked --no-default-features --bench scan_small_files --no-run
python3 scripts/run-limited.py -- cargo bench --locked --no-default-features --bench scan_small_files

# Integrasi pada image MySQL lokal, container disposable bergantian
bash scripts/test-rust-mysql.sh
```

Test memakai fixture sintetis di `tests/fixtures/rust` secara otomatis, dengan indeks output sementara. Integrasi memakai container tanpa network/port dan tidak membaca config atau database pengguna. Hasil benchmark historis dan validasi terdapat di `PLAN.md`; kontrak serta batas decoder/platform terdapat di [RUST.md](RUST.md).
