# Changelog

## 0.1.0 (belum dirilis)
- **Pemisahan jalur masukan di `CRUDRepository`**: `filters`/`sort` = kode server tepercaya (semua kolom,
  salah ketik → `ValueError`); `client_filters`/`client_sort` = input klien (whitelist + daftar nama sensitif,
  → `InvalidQueryError`). Berlaku untuk `find`, `count`, `paginate`. Sebelumnya `filters` dan `sort` dibatasi
  seperti input klien sehingga kode server tidak bisa memfilter kolom seperti `token`.
  Perubahan perilaku: `sort`/`filters` kini TIDAK lagi dibatasi — data request harus lewat `client_*`.
  `filters` dan `client_filters` digabung dengan AND (klien tidak bisa melonggarkan filter server);
  `client_sort` yang kosong jatuh kembali ke `sort`/`default_sort`.
- Konfigurasi salah di konstruktor (`filterable_fields`/`search_fields` berisi kolom tak ada) kini `ValueError`.
- `dbkit`, `crud`, `sqlio`, `audit`, `web`.
- Operasi tulis repository berjalan dalam SAVEPOINT; SQLite memakai `BEGIN` eksplisit.
- Mendukung Python 3.11 – 3.14 (diuji 3.11, 3.12, 3.13, 3.14).
- Batas bawah dependency dinaikkan ke set versi terbaru (lihat `constraints.txt`): SQLModel 0.0.51, SQLAlchemy 2.1.10,
  Pydantic 2.14.4, FastAPI 0.168.3, aiosqlite 0.22.1, asyncpg 0.32.0, aiomysql 0.3.2, openpyxl 3.1.5, dst.
  Akibatnya SQLAlchemy 2.0.x dan FastAPI < 0.168 tidak lagi didukung.
- Batas `PyMySQL<1.2` dihapus (tidak diperlukan dengan SQLAlchemy >= 2.1).
- `constraints-min.txt` dan varian CI `lowest` diganti `constraints.txt` dan varian `pinned` (+ `latest` untuk deteksi dini perubahan upstream).
- `asyncio_default_fixture_loop_scope = "function"` di konfigurasi pytest.
- Contoh aplikasi siap jalan di `examples/quickstart.py` (diuji otomatis lewat `tests/test_example.py`).
