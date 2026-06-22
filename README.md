# binlog-explorer

Tool untuk mem-parse, mengindeks, dan memulihkan event dari MySQL binary log (binlog). Tersedia dalam dua mode: **CLI** untuk scripting/automasi, dan **TUI** (Terminal UI) interaktif berbasis Bubble Tea.

---

## Fitur

- **Scan** — baca file binlog dari folder, ekstrak event INSERT/UPDATE/DELETE, simpan ke indeks SQLite
- **List** — query dan filter event dari indeks berdasarkan schema, tabel, aksi, dan rentang waktu
- **Restore** — *undo* perubahan spesifik: balikkan INSERT→DELETE, DELETE→INSERT, UPDATE→nilai sebelumnya
- **Recover** — *replay* ulang event dari titik waktu tertentu ke DB (untuk pemulihan setelah crash/data loss)
- **Settings** — konfigurasi koneksi MySQL dan SQLite langsung dari TUI, disimpan ke `config.yaml`
- Parallel scanning dengan worker pool yang dapat dikonfigurasi
- Skip otomatis file yang sudah pernah di-scan (incremental), dapat di-override dengan `--clear`
- Skip log otomatis untuk event yang gagal dieksekusi saat recover (duplicate key, no rows affected)

---

## Struktur Project

```
.
├── main.go
├── config.yaml
├── go.mod
├── go.sum
├── cmd/
│   ├── root.go        # Entry point Cobra, flag global (--config, --index, --dsn)
│   ├── scan.go        # Subcommand: scan
│   ├── list.go        # Subcommand: list
│   ├── restore.go     # Subcommand: restore
│   ├── recover.go     # Subcommand: recover
│   ├── tui.go         # Subcommand: tui
│   └── style.go       # ANSI color helpers untuk output CLI
├── config/
│   └── config.go      # Struct Config, Load(), Save(), DSN()
├── parser/
│   └── parser.go      # ParseFile(), column cache (namespace per DSN), ClearCache()
├── store/
│   └── store.go       # SQLite store: InsertBatch, QueryEvents, migrate
└── tui/
    ├── app.go          # AppModel, routing antar halaman
    ├── menu.go         # Halaman menu utama
    ├── scan_page.go    # Halaman scan
    ├── list_page.go    # Halaman list events
    ├── restore_page.go # Halaman restore/undo
    ├── recover_page.go # Halaman recover/replay
    ├── settings.go     # Halaman settings
    ├── keys.go         # Key bindings
    ├── styles.go       # Lipgloss styles
    └── helpers.go      # parseTimeTUI
```

---

## Requirement

- Go 1.21+
- MySQL 5.7 / 8.x (dengan `binlog_format = ROW` dan `binlog_row_image = FULL`)
- Akses baca ke file binlog (biasanya di `/var/lib/mysql/`)
- User MySQL harus punya akses ke `information_schema` untuk membaca struktur kolom

### Aktifkan ROW binlog di MySQL

```ini
# my.cnf / my.ini
[mysqld]
binlog_format     = ROW
binlog_row_image  = FULL
log_bin           = /var/lib/mysql/mysql-bin
```

---

## Instalasi

```bash
git clone https://github.com/youruser/binlog-explorer.git
cd binlog-explorer
go build -o binlog-explorer .
```

---

## Konfigurasi

Buat file `config.yaml` di direktori yang sama dengan binary:

```yaml
mysql:
  host: 172.16.17.10
  port: 3306
  user: root
  password: yourpassword
  database: mydb

schema_mapping:
  singkil: singkil   # binlog_schema: target_db_schema

sqlite:
  path: binlog.db
```

**`schema_mapping`** digunakan ketika nama schema di binlog berbeda dengan nama database target saat restore/recover. Contoh: binlog mencatat schema `singkil`, tapi Anda ingin restore ke database `sik_singkil2`.

Path config default adalah `config.yaml` di direktori kerja. Override dengan flag `--config`:

```bash
binlog-explorer --config /etc/binlog-explorer/config.yaml scan /var/lib/mysql
```

---

## Penggunaan CLI

### Global Flags

| Flag | Default | Keterangan |
|------|---------|------------|
| `--config` | `config.yaml` | Path ke file konfigurasi |
| `--index` | *(dari config)* | Override path SQLite index |
| `--dsn` | *(dari config)* | Override MySQL DSN secara langsung |

---

### `scan` — Indeks file binlog

```bash
binlog-explorer scan /var/lib/mysql
binlog-explorer scan /var/lib/mysql --clear           # hapus indeks lama sebelum scan
binlog-explorer scan /var/lib/mysql --workers 8       # gunakan 8 parallel worker
```

| Flag | Default | Keterangan |
|------|---------|------------|
| `--clear` | `false` | Hapus indeks file lama sebelum scan ulang |
| `--workers` | `4` | Jumlah goroutine parallel |

Tool hanya memproses file dengan nama `mysql-bin.*` atau `binlog.*`. File yang sudah pernah di-scan dilewati otomatis kecuali `--clear` diberikan.

---

### `list` — Lihat event dari indeks

```bash
binlog-explorer list
binlog-explorer list --schema mydb --table users
binlog-explorer list --action DELETE --from "2026-05-21 08:00:00" --to "2026-05-21 09:00:00"
binlog-explorer list --limit 100
```

| Flag | Keterangan |
|------|------------|
| `--schema` | Filter berdasarkan nama schema |
| `--table` | Filter berdasarkan nama tabel |
| `--action` | Filter: `INSERT`, `UPDATE`, atau `DELETE` |
| `--from` | Timestamp awal (`2006-01-02 15:04:05`) |
| `--to` | Timestamp akhir |
| `--limit` | Jumlah maksimum event (default: 50, `0` = unlimited) |

---

### `restore` — Undo perubahan (revert)

Menghasilkan SQL kebalikan dari event: INSERT dibalik menjadi DELETE, DELETE menjadi INSERT, UPDATE dikembalikan ke nilai `before`.

```bash
# Dry-run (preview SQL saja, tidak dieksekusi)
binlog-explorer restore --schema mydb --table orders --action DELETE

# Restore event tunggal by ID
binlog-explorer restore --event-id 42 --dry-run=false

# Simpan SQL ke file
binlog-explorer restore --from "2026-05-21 08:00:00" --output revert.sql

# Langsung eksekusi ke DB
binlog-explorer restore --table payments --dry-run=false
```

| Flag | Default | Keterangan |
|------|---------|------------|
| `--dry-run` | `true` | Preview SQL tanpa mengeksekusi |
| `--event-id` | `0` | Restore satu event spesifik by ID |
| `--schema` | *(semua)* | Filter schema |
| `--table` | *(semua)* | Filter tabel |
| `--action` | *(semua)* | Filter aksi |
| `--from` / `--to` | — | Rentang waktu |
| `--output` | — | Simpan SQL ke file |

---

### `recover` — Replay ulang event (forward recovery)

Digunakan untuk memulihkan data setelah crash: replay ulang semua event dari titik waktu tertentu ke DB target.

```bash
# Preview + pilihan interaktif
binlog-explorer recover --from "2026-05-21 02:00:00"

# Langsung eksekusi ke DB
binlog-explorer recover --from "2026-05-21 02:00:00" --to "2026-05-21 08:30:00" --execute

# Simpan ke file SQL
binlog-explorer recover --from "2026-05-21 02:00:00" --output recovery.sql

# Filter schema tertentu
binlog-explorer recover --from "2026-05-21 02:00:00" --schema mydb --execute
```

| Flag | Keterangan |
|------|------------|
| `--from` | *(wajib)* Timestamp awal recovery |
| `--to` | Timestamp akhir (opsional) |
| `--execute` | Langsung eksekusi ke DB |
| `--output` | Simpan SQL ke file |
| `--schema` | Filter schema tertentu |

Event yang di-skip (duplicate key, no rows affected) dicatat otomatis ke file `recover_skip_YYYYMMDD_HHMMSS.log`.

---

### `tui` — Mode interaktif

```bash
binlog-explorer tui
binlog-explorer tui --config /path/to/config.yaml
```

---

## TUI — Panduan Navigasi

Jalankan dengan `binlog-explorer tui`. Navigasi menggunakan keyboard:

| Key | Fungsi |
|-----|--------|
| `↑` / `↓` atau `k` / `j` | Navigasi menu / pindah field |
| `Tab` | Pindah ke field berikutnya |
| `Enter` | Pilih / konfirmasi |
| `Esc` | Kembali ke menu sebelumnya |
| `q` atau `Ctrl+C` | Keluar |

### Halaman Scan
- Masukkan path folder binlog, tekan `Enter` untuk mulai scan
- `Ctrl+X` untuk toggle "clear existing index"
- Progress ditampilkan real-time per file

### Halaman List Events
- Isi filter (schema, tabel, aksi, rentang waktu, limit), navigasi dengan `Tab`/`↑↓`
- Pilih **Run Query** dan tekan `Enter`
- Hasil dapat di-scroll dengan `↑↓` / `PgUp` / `PgDn`

### Halaman Restore
- Filter event yang ingin di-revert
- **Preview SQL** — tampilkan SQL tanpa eksekusi
- **Execute Now** — langsung eksekusi, atau tekan `x` dari halaman preview

### Halaman Recover
- Isi rentang waktu **From** (wajib) dan **To** (opsional)
- **Execute to DB** — replay langsung ke database
- **Save SQL File** — simpan ke file, isi field Output terlebih dahulu
- Dari halaman preview: `x` untuk execute, `s` untuk save file

### Halaman Settings
- Edit koneksi MySQL, path SQLite, dan schema mapping
- **Save** untuk menyimpan ke `config.yaml`

---

## Cara Kerja

```
File Binlog (.000001, .000002, ...)
         │
         ▼
   parser.ParseFile()
   - Baca TableMapEvent → dapat nama schema & tabel
   - Baca RowsEvent → baris before/after
   - Query information_schema untuk nama kolom (di-cache per DSN+schema.tabel)
         │
         ▼
   store.InsertBatch()
   - Simpan ke SQLite (events table)
   - Catat file sebagai sudah di-scan (scanned_files table)
         │
         ▼
   store.QueryEvents() → list / restore / recover
```

### Schema Mapping

Binlog mencatat nama schema **asli** di server sumber. Jika nama database di server tujuan berbeda, gunakan `schema_mapping` di config:

```yaml
schema_mapping:
  nama_di_binlog: nama_di_db_tujuan
```

Mapping ini diterapkan saat query kolom ke `information_schema` (saat scan) dan saat generate SQL restore/recover.

---

## Format Waktu

Semua input waktu menggunakan format:

```
2006-01-02 15:04:05   (lengkap)
2006-01-02 15:04      (tanpa detik)
2006-01-02            (tanggal saja)
```

Timezone menggunakan **local time** sistem.

---

## Tips

**Binlog di server remote** — salin file binlog ke lokal terlebih dahulu, atau mount via SSHFS/NFS, lalu arahkan path scan ke sana. Koneksi MySQL (`host` di config) tetap ke server yang memiliki schema untuk lookup kolom.

**Incremental scan** — jalankan `scan` secara berkala. File yang sudah di-scan dilewati otomatis. Gunakan `--clear` hanya jika ingin membangun ulang indeks dari awal.

**Recover partial** — gunakan `--schema` untuk membatasi recovery ke satu database saja, berguna jika server host banyak schema berbeda.

**Skip log** — setelah `recover --execute`, cek file `recover_skip_*.log` untuk melihat event yang tidak berhasil diaplikasikan beserta SQL-nya untuk dijalankan manual jika diperlukan.
