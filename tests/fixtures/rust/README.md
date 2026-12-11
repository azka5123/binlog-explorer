# Fixture sintetis Rust

Fixture ini dibekukan dari implementasi lama untuk memeriksa kompatibilitas SQL, row, snapshot, transaksi dan checkpoint. Tidak berisi data binlog atau kredensial pengguna. Nama `go-*` menandai asal historis fixture; penggunaannya tidak memerlukan Go.

`cargo test` membaca fixture ini secara otomatis. Scan/resume memakai indeks sementara; fixture sumber tidak ditulis ulang. Benchmark memakai `bench/` dan menyalin binlog ke direktori sementara sebelum pengukuran.
