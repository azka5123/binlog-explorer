# binlog-explorer

Tool untuk mem-parse, mengindeks, dan memulihkan event dari MySQL binary log (binlog). Tersedia dalam dua mode: **CLI** untuk scripting/automasi, dan **TUI** (Terminal UI) interaktif berbasis Bubble Tea.

Panduan teknis tersedia di [docs/](docs/): [scan incremental](docs/incremental-scan.md), [format row](docs/row-format.md), [metadata schema](docs/schema-metadata.md), [transaksi](docs/transactions.md), dan [investigasi event](docs/investigation.md).

---

## Fitur

- **Scan** — baca file binlog dari folder, ekstrak event INSERT/UPDATE/DELETE, simpan ke indeks SQLite
- **List** — filter schema/tabel/aksi/waktu/PK, pagination, detail before/after, dan preview restore event terpilih
- **Restore** — *undo* perubahan spesifik: balikkan INSERT→DELETE, DELETE→INSERT, UPDATE→nilai sebelumnya
- **Recover** — *replay* ulang event dari titik waktu tertentu ke DB (untuk pemulihan setelah crash/data loss)
- **Settings** — konfigurasi koneksi MySQL dan SQLite langsung dari TUI, disimpan ke `config.yaml`
- **Migrate** — upgrade indeks SQLite ke v3 secara eksplisit, dengan backup sebelum perubahan schema
- Urutan recover berdasarkan nomor file, posisi event, dan baris; restore menggunakan urutan terbalik
- Identitas sumber binlog dan filter `--source-id` untuk memisahkan riwayat dari server/folder berbeda
- Row v2 menjaga presisi BIGINT/DECIMAL, NULL, charset teks, dan byte binary; generator SQL bersama untuk CLI/TUI
- Scan berurutan per sumber untuk menjaga state transaksi lintas file
- Scan incremental dengan checkpoint: file aktif yang bertambah hanya menambah event baru, retry tanpa duplikasi
- Laporan hasil per transaksi/event, termasuk rollback dan konflik saat recover/restore

---

## Struktur Project

```text
.
├── main.go             # Entry point
├── config.yaml         # Konfigurasi lokal
├── config.yaml.example # Template konfigurasi tanpa kredensial lokal
├── go.mod / go.sum     # Versi Go dan dependency
├── cmd/                # CLI: scan, list, migrate, restore, recover, tui
├── config/             # Load/save konfigurasi dan DSN
├── parser/             # Decoder binlog dan scan incremental
├── metadata/           # Metadata tabel, snapshot dan schema historis
├── rowdata/            # Encoding row bertipe, validasi dan diff
├── sqlgen/             # Generator SQL, preflight dan pemeriksaan konflik
├── store/              # SQLite, migrasi, checkpoint, filter/page dan planner
├── transactions/       # Pelacak batas transaksi sumber
├── operations/         # Planning dan export SQL bersama
├── executor/           # Eksekusi transaksi target, session dan laporan
├── tui/                # Halaman dan navigasi terminal
├── tests/              # Seluruh test dikelompokkan per paket
├── scripts/            # Fixture dan pengujian integrasi MySQL
├── docs/               # Panduan teknis
└── PLAN.md             # Disediakan untuk rencana berikutnya
```

---

## Requirement

- Go **1.26.4 atau lebih baru**, mengikuti versi minimum dalam `go.mod`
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
git clone https://github.com/azka5123/binlog-explorer.git
cd binlog-explorer
go version
GOMAXPROCS=1 GOMEMLIMIT=96MiB GOGC=30 go build -p 1 -o binlog-explorer .
./binlog-explorer --help
```

Jika sudah memiliki checkout, jalankan perintah build di folder proyek setelah memperbarui kode. Seluruh contoh berikut memakai binary lokal `./binlog-explorer`; build ulang setelah kode berubah. Build pertama memerlukan akses download dependency bila cache belum tersedia. `GOMEMLIMIT` adalah target GC, bukan batas keras total RAM; `-p 1` membatasi kompilasi paralel.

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
| `resources.max_memory_mb` | `96` | Target soft memory runtime Go dalam MiB, minimum 16 |
| `resources.max_procs` | `1` | CPU runtime Go melalui GOMAXPROCS; tidak menambah worker scan |
| `resources.gc_percent` | `30` | Target pertumbuhan heap sebelum GC; minimum 1, lebih kecil lebih sering GC |

Field yang tidak ditulis atau bernilai `0` memakai default di atas, sehingga config lama tetap dapat dibaca. Nilai negatif dan ukuran yang tidak valid ditolak sebelum membuka indeks. CLI `scan --workers` mengoverride `scan.workers`; CLI/TUI menampilkan jumlah yang diminta dan jumlah efektif. Satu binary event tidak dipecah dan dapat melebihi batas batch.

Pengaturan `resources` diterapkan saat startup CLI/TUI dan mendahului nilai environment GOMEMLIMIT/GOMAXPROCS/GOGC. Jalankan ulang aplikasi setelah mengubah config. `max_memory_mb` membantu GC mengendalikan memori Go, **bukan batas keras RSS seluruh proses**; alokasi OS/SQLite dan event besar dapat membuat RAM lebih tinggi. Build/test serta container MySQL memakai pengaturan terpisah. Untuk mesin dengan RAM terbatas, gunakan default konservatif dan batch kecil.

`mysql` dipakai untuk lookup metadata live saat scan dan sebagai target restore/recover. Bila sumber dan target berada di server berbeda, pilih file config/DSN yang sesuai untuk masing-masing perintah. List, preview dan export membaca indeks tanpa koneksi target.

**`schema_mapping`** digunakan ketika nama schema di binlog berbeda dengan nama database target saat restore/recover. Contoh: binlog mencatat schema `singkil`, tapi Anda ingin restore ke database `sik_singkil2`.

Path config default adalah `config.yaml` di direktori kerja. Override dengan flag `--config`:

```bash
./binlog-explorer --config /etc/binlog-explorer/config.yaml scan /var/lib/mysql
```

---

## Penggunaan CLI

### Mulai dari indeks baru

Setelah menyesuaikan config, gunakan Source ID yang konsisten:

```bash
./binlog-explorer --index binlog-v3.db --source-id server-utama scan ./binlog
./binlog-explorer --index binlog-v3.db --source-id server-utama list --page-size 50
./binlog-explorer --index binlog-v3.db --source-id server-utama list --event-id 42
./binlog-explorer --source-id server-utama tui
```

Ganti `./binlog` dengan folder sumber dan `42` dengan ID dari hasil list. Indeks baru langsung memakai v3. Untuk indeks lama, baca bagian migrasi; migrasi sendiri tidak mengisi metadata/batas transaksi yang tidak pernah tercatat.

### Global Flags

| Flag | Default | Keterangan |
|------|---------|------------|
| `--config` | `config.yaml` | Path ke file konfigurasi |
| `--index` | *(dari config)* | Override path SQLite index |
| `--dsn` | *(dari config)* | Override MySQL DSN secara langsung |
| `--source-id` | *(scan: hash folder; query: semua)* | Identitas stream binlog; dipakai juga sebagai nilai awal field Source ID di TUI |

`--index`/`--dsn` berlaku pada operasi CLI; TUI membaca nilainya dari config. File config tetap harus tersedia meskipun override CLI digunakan. Gunakan `./binlog-explorer <perintah> --help` untuk memeriksa flag suatu subcommand.

---

### `migrate` — Upgrade indeks ke SQLite v3

Indeks baru langsung memakai schema SQLite v3. Membuka indeks v0/v1/v2 tidak mengubah schema. List tetap dapat membaca indeks lama; scan baru meminta migrasi eksplisit:

```bash
./binlog-explorer --index binlog.db migrate
./binlog-explorer --index binlog.db migrate --backup binlog.before-v3.db
```

Migrasi mempertahankan data, ID event, snapshot dan checkpoint lama; menambahkan tiga tabel transaksi sumber, keanggotaan event dan checkpoint state. Upgrade v0/v1 juga menambahkan identitas urutan, checkpoint dan snapshot metadata schema. Event lama dengan urutan lengkap tetap dapat preview SQL lama, tetapi **execute memerlukan batas transaksi dari scan baru**; migrasi tidak menebak BEGIN/COMMIT. Backup default bernama `<index>.pre-v3.<timestamp>.db`; file backup yang sudah ada tidak ditimpa. Backup dibuat melalui SQLite `VACUUM INTO` agar mencakup data committed di WAL. Jalankan migrasi ketika proses lain tidak sedang menulis indeks.

Metadata urutan yang tidak tersedia pada event lama tidak dapat diisi lewat migrasi. **List tetap tersedia; event tanpa metadata urutan tetap ditolak untuk operasi restore/recover.** Scan ulang ke indeks baru untuk operasi tersebut:

```bash
./binlog-explorer --index binlog-v3.db --source-id server-utama scan /path/to/binlogs
./binlog-explorer --index binlog-v3.db --source-id server-utama list
```

Indeks lama tetap tersedia untuk melihat ID lama. Scan ulang menghasilkan ID baru. Binary lama tidak didukung untuk menulis indeks v3; gunakan backup sebelum migrasi jika perlu kembali ke versi aplikasi lama.

---

### `scan` — Indeks file binlog

```bash
./binlog-explorer scan /var/lib/mysql
./binlog-explorer --index binlog-v3.db scan /var/lib/mysql # indeks baru untuk batas transaksi
./binlog-explorer scan /var/lib/mysql --workers 1       # urutan sumber serial
./binlog-explorer scan /var/lib/mysql --source-id server-utama
# Snapshot historis yang sesuai schema sumber dan rentang binlog
./binlog-explorer --source-id server-utama scan ./binlog --metadata-file schema-history.json
# Nonaktifkan metadata_file dari config untuk satu scan
./binlog-explorer --source-id server-utama scan ./binlog --metadata-file ""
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
./binlog-explorer list
./binlog-explorer list --schema singkil --table users
./binlog-explorer list --action DELETE --from "2026-11-10 08:00:00" --to "2026-11-10 09:00:00"
./binlog-explorer list --limit 100
./binlog-explorer --source-id server-utama list --table users --pk 42 --page-size 50
./binlog-explorer --source-id server-utama list --table users --pk 42 --page-size 50 --cursor '<Next cursor>'
./binlog-explorer --source-id server-utama list --event-id 42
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
./binlog-explorer list --table items --page-size 50 --key '{"code":{"type":"unsigned","value":"18446744073709551615"},"part":{"type":"text","value":"B","charset":"utf8mb4"}}'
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
./binlog-explorer --source-id server-utama restore --from "2026-11-10 08:00:00" --to "2026-11-10 08:30:00"

# Export SQL transaksi tanpa eksekusi
./binlog-explorer --source-id server-utama restore --from "2026-11-10 08:00:00" --to "2026-11-10 08:30:00" --output revert.sql

# Preview satu event; partial dipilih secara eksplisit
./binlog-explorer --source-id server-utama restore --event-id 42 --allow-partial-transactions

# Execute pilihan yang sama: tampilkan SQL, lalu konfirmasi y/N
./binlog-explorer --source-id server-utama restore --event-id 42 --allow-partial-transactions --dry-run=false --report restore-report.json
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
./binlog-explorer --source-id server-utama recover --from "2026-11-10 02:00:00" --to "2026-11-10 08:30:00"

# Export SQL transaksi tanpa eksekusi
./binlog-explorer --source-id server-utama recover --from "2026-11-10 02:00:00" --to "2026-11-10 08:30:00" --output recovery.sql

# Execute tanpa prompt konfirmasi, dengan laporan JSON
./binlog-explorer --source-id server-utama recover --from "2026-11-10 02:00:00" --to "2026-11-10 08:30:00" --execute --report recovery-report.json

# Subset schema sumber, diizinkan secara eksplisit jika memotong transaksi
./binlog-explorer --source-id server-utama recover --from "2026-11-10 02:00:00" --to "2026-11-10 08:30:00" --schema singkil --allow-partial-transactions --output recovery-singkil.sql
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

### `tui` — Mode interaktif

```bash
./binlog-explorer tui
./binlog-explorer --config /path/to/config.yaml --source-id server-utama tui
```

TUI menggunakan koneksi dan path SQLite dari config. Override `--index` dan `--dsn` saat ini digunakan oleh subcommand CLI; untuk TUI, sesuaikan config atau gunakan halaman Settings. Source ID dari `--source-id` menjadi nilai awal form selama sesi dan tidak disimpan ke YAML.

---

## TUI — Panduan Navigasi

Jalankan dengan `./binlog-explorer tui`. Navigasi menggunakan keyboard:

| Key | Fungsi |
|-----|--------|
| `↑` / `↓` | Navigasi menu, field atau row hasil |
| `k` / `j` | Navigasi menu/row; pada input tetap menjadi teks |
| `Tab` | Pindah field berikutnya; Scan/List/Restore/Recover mendukung `Shift+Tab` untuk kembali |
| `Enter` | Pilih / konfirmasi |
| `Esc` | Kembali ke layar/form sebelumnya; saat list loading membatalkan query |
| `q` atau `Ctrl+C` | Keluar pada menu/preview; saat mengisi form `q` adalah teks, `Ctrl+C` keluar |

### Halaman Scan

- Masukkan path folder binlog, tekan `Enter` untuk mulai scan
- Gunakan `Tab`/`Shift+Tab` untuk berpindah ke field **Source ID**; kosong berarti hash folder canonical
- Source ID hasil scan menjadi nilai awal filter pada halaman lain selama sesi TUI
- `Ctrl+X` untuk toggle "clear existing index"
- Snapshot historis diambil dari `metadata_file` pada config; form Scan belum mempunyai field path metadata tersendiri
- Worker dan batch mengikuti bagian `scan` pada config; pengaturan `resources` dipakai sejak TUI dimulai
- Progress ditampilkan per file beserta new events, unchanged, pending dan error; proses sumber berjalan serial

### Halaman List Events

- Isi schema, tabel, aksi, waktu, Source ID, Key/PK, dan page size (default 50, maksimum 200). Gunakan JSON bertipe untuk composite key.
- Pilih **Run Query**. Query berjalan asynchronous dengan loading; `Esc` membatalkan, deadline 20 detik.
- `↑↓` memilih row, `PgUp/PgDn` berpindah pilihan dalam halaman; `n/→` halaman berikutnya, `p/←` sebelumnya. `Home/F5` refresh dengan batas ID baru.
- `Enter` membuka before/after, penanda `*` untuk kolom berubah, metadata PK dan konteks transaksi; `Esc` kembali ke pilihan sebelumnya.
- `r` membuka preview restore untuk tepat satu event terpilih. `Ctrl+P` mengizinkan partial hanya dari transaksi committed lengkap; `x` tersedia bila planner menyatakan pilihan layak execute.

List menyimpan ringkasan satu halaman dan maksimum 128 bookmark navigasi. Detail/preview membatasi teks tampilan sekitar 256 KiB dan nilai panjang dipotong dengan penanda; pemotongan tampilan tidak mengubah row atau SQL yang dijalankan. `Esc` dari preview/hasil restore kembali ke list beserta posisi pilihan.

### Halaman Restore

- Filter event yang ingin di-revert
- Gunakan Source ID untuk memilih satu riwayat binlog; event legacy membutuhkan scan ulang
- **Preview SQL** — tampilkan SQL tanpa eksekusi
- **Execute Now** — membuka preview terlebih dahulu; tekan `x` setelah meninjau pilihan
- `Ctrl+P` memilih partial, `Ctrl+N` memilih continue setelah rollback; mengubah partial mengembalikan form untuk membuat preview baru

### Halaman Recover

- Isi rentang waktu **From** (wajib) dan **To** (opsional)
- Pilih Source ID bila indeks memuat lebih dari satu sumber; preview menampilkan SQL dalam urutan replay
- **Execute to DB** — membuka preview; tekan `x` setelah meninjau cakupan
- **Save SQL File** — membuka preview export; isi Output File, lalu tekan `s` untuk menyimpan
- Dari halaman preview: `x` untuk execute, `s` untuk save file, `Esc` kembali ke form
- `Ctrl+P` memilih partial, `Ctrl+N` memilih continue setelah rollback

Saat restore/recover sedang execute, `q`/`Ctrl+C` meminta pembatalan context. Tunggu rollback dan pemulihan session selesai sebelum navigasi berikutnya.

### Halaman Settings

- Edit koneksi MySQL, path SQLite, dan satu pasangan schema mapping. Untuk banyak pasangan mapping, `metadata_file`, `scan`, atau `resources`, edit YAML langsung; menyimpan pasangan mapping lewat Settings menggantikan mapping dengan pasangan tersebut. Bagian scan/resources yang sudah ada tetap dipertahankan saat Save
- **Save** untuk menyimpan ke path config yang dipakai saat memulai TUI (`--config`, default `config.yaml`)

---

## Cara Kerja

```text
File binlog berurutan per Source ID
    ↓
parser.ScanFile()
    Verifikasi snapshot/hash dan checkpoint
    Pulihkan konteks decoder dan state transaksi
    RowsEvent.Table → metadata live atau snapshot historis
    Encode row v2, typed key dan ordinal transaksi
    ↓
store.FileScan.Write()
    Simpan batch event + snapshot + relasi/state transaksi + checkpoint atomik
    ↓
List: QueryPage() → InspectEvent() → detail/preview terpilih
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

Sebelum execute pada CLI/TUI, preflight memeriksa seluruh pilihan terhadap target hasil mapping: kolom lengkap, kompatibilitas tipe nilai/charset, NULL/key, dan generated column. Kegagalan menghentikan operasi sebelum statement pertama. Generated column belum didukung untuk execute. Untuk event dengan snapshot, preflight juga membandingkan definisi lengkap, urutan kolom/PK, collation dan flag nullable dengan snapshot decoding. Snapshot lookup live tetap tidak membuktikan schema sumber historis. Scan `--metadata-file schema-history.json --source-id server-utama` memakai metadata yang diberikan pengguna, memeriksa rentang dan fingerprint table map, serta menandai event `verified`. Opsi setara di TUI adalah `metadata_file: schema-history.json` pada config. Format, batas ukuran, dan contoh tersedia di [metadata schema](docs/schema-metadata.md). Preflight dan DML memakai satu koneksi; perubahan DDL target bersamaan tetap perlu dihindari karena definisi dapat berubah setelah preflight. Preview/export tetap tersedia tanpa koneksi metadata target, sehingga SQL export perlu diverifikasi sebelum dijalankan di luar aplikasi.

### Ketepatan nilai dan SQL

Restore/recover memakai generator yang sama pada CLI/TUI, dengan urutan kolom deterministik dan identifier yang di-escape. Predicate NULL memakai `IS NULL`. BIGINT dan DECIMAL tidak melewati pembulatan `float64`; teks dan binary menggunakan hex literal, sehingga kutip/backslash dan byte asli tetap terjaga pada `NO_BACKSLASH_ESCAPES`. TIMESTAMP disimpan sebagai epoch UTC untuk menghasilkan instant yang sama pada timezone sesi target berbeda.

JSON row lama tetap dapat dibaca, tetapi presisi/byte yang sudah hilang pada scan lama membutuhkan scan ulang binlog asli. Metadata historis diberikan melalui snapshot berentang; lookup live tidak membuktikan struktur historis. Eksekusi berdasarkan transaksi asli tersedia untuk event hasil scan v3 dengan batas committed lengkap. Kontrak format dan batasan tersedia di [docs/row-format.md](docs/row-format.md).

### Transaksi sumber dan eksekusi

Scan menyimpan BEGIN/GTID/XID/COMMIT/ROLLBACK, ordinal logis dan state lintas file dalam SQLite v3. CLI/TUI memakai planner bersama yang memeriksa seluruh anggota transaksi, termasuk yang tidak lolos filter. Unknown/open/rolled_back/incomplete, DDL/XA/compressed dan target selain InnoDB ditolak untuk execute. EOF/ROTATE bukan COMMIT.

```bash
./binlog-explorer --index binlog-v3.db --source-id server-utama scan /path/to/binlogs
./binlog-explorer --index binlog-v3.db --source-id server-utama recover --from 2026-11-09 --output replay.sql
./binlog-explorer --index binlog-v3.db --source-id server-utama recover --from 2026-11-09 --execute --report recovery-report.json
./binlog-explorer --index binlog-v3.db --source-id server-utama restore --event-id 42 --allow-partial-transactions
```

`--allow-partial-transactions` mengizinkan subset hanya dari transaksi sumber committed lengkap. `--continue-on-error` melanjutkan ke transaksi berikutnya setelah rollback berhasil; hasil COMMIT/ROLLBACK unknown selalu menghentikan proses. Duplicate, warning, gagal membaca affected count, dan affected count selain satu membatalkan grup. Matching post-state hanya observasi kondisi row, bukan bukti seluruh transaksi/GTID telah diterapkan. Keberhasilan dihitung setelah COMMIT; `--report` menyimpan status per grup dan ID event gagal tanpa pesan error DB mentah.

TUI menyediakan **Ctrl+P** untuk partial dan **Ctrl+N** untuk continue; pilihan terlihat pada form/preview. Tombol Execute restore menampilkan preview terlebih dahulu; `x` menjalankan pilihan yang sudah ditinjau. Saat execute, `q`/Ctrl+C membatalkan context dan menunggu rollback/pemulihan session selesai sebelum navigasi berikutnya.

SQL export transaksi memuat START TRANSACTION/COMMIT, sumber/target, jumlah row asli/terpilih, partial flag dan pemulihan session. SQL strict tidak memakai INSERT IGNORE; FK checks tetap aktif. Client SQL luar aplikasi mengendalikan berhenti pada error dan tidak memeriksa warning/affected count seperti executor. Efek trigger/eksternal dan engine sumber historis tidak dibuktikan otomatis. Jalur preview lama tetap tersedia untuk event tanpa relasi transaksi, dengan label legacy dan tanpa jaminan atomicity. Kontrak lengkap: [transaksi sumber](docs/transactions.md).

---

## Format waktu

CLI/TUI menerima tanggal dan jam dalam timezone lokal sistem. Batas From/To bersifat inklusif; From tidak boleh sesudah To. Contoh format:

```text
2026-11-10 08:00:00
2026-11-10 08:00
2026-11-10
```

Tanggal tanpa jam berarti pukul 00:00:00. Pastikan rentang yang dipilih mencakup transaksi sumber lengkap bila akan execute.

## Pengujian

Untuk unit test dengan penggunaan RAM rendah:

```bash
GOMAXPROCS=1 GOMEMLIMIT=96MiB GOGC=30 go test -vet=off -p 1 ./...
GOMAXPROCS=1 GOMEMLIMIT=96MiB GOGC=30 go vet -p 1 ./transactions ./metadata ./rowdata ./config
```

`GOMEMLIMIT` adalah target GC, bukan batas keras seluruh proses. Test dijalankan serial; vet dipisahkan agar test tidak menjalankan vet dependency besar. Contoh vet dibatasi pada paket ringan; vet untuk seluruh paket dapat melampaui 512 MiB meskipun target GC rendah. Integrasi `scripts/test-mysql.sh` memakai satu container bergantian, batas RAM container 512 MiB (RAM+swap 768 MiB), satu CPU, buffer pool 32 MiB, serta fixture kecil. Integrasi dapat gagal karena batas container tanpa menghabiskan RAM host; jangan menjalankan scan folder penuh bersamaan dengan test.

Integrasi opsional memakai Docker dengan image MySQL yang sudah tersedia lokal:

```bash
# Kedua versi bergantian
bash scripts/test-mysql.sh
# Hanya MySQL 5.7 atau 8.0
bash scripts/test-mysql.sh 5.7
bash scripts/test-mysql.sh 8.0
```

`scripts/test-mysql.sh` membangun binary test dan menjalankan fixture sintetis pada container sementara; `scripts/mysql-fixture.sh` menyiapkan server, binlog dan baseline. Container memakai `--pull=never`, sehingga image harus tersedia sebelum menjalankan skrip. Pengujian tidak memakai config/data MySQL pengguna. Seluruh file test berada di `tests/`.
