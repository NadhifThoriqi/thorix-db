# thorix-db

Toolkit backend **async-first** dan **type-safe** (lolos Pylance/pyright *strict*) untuk **FastAPI + SQLModel**.
Satu paket, empat modul, satu set dependency opsional — bekerja di **SQLite, MySQL/MariaDB, dan PostgreSQL**.

| Modul | Isi |
|---|---|
| `thorix_db.dbkit` | `Database`, `DatabaseSettings` — engine, session, lifespan, health check |
| `thorix_db.crud` | `CRUDRepository[Model, Create, Update]`, `Page[T]`, penerjemah error |
| `thorix_db.sqlio` | `export_table`, `import_table`, `stream_csv`, `stream_json` |
| `thorix_db.audit` | `TimestampMixin`, `SoftDeleteMixin`, `AuditedMixin`, `AuditLog` |
| `thorix_db.web` | `install_error_handlers(app)` — error repository → JSON 400/404/409 |

## Install

Pilih satu: **dari GitHub** (paling mudah, tanpa clone) atau **dari folder lokal** (bila ingin mengedit kode).
Jalankan di dalam venv yang sudah aktif. Kedua cara menyaratkan Python 3.11+.

### A. Dari GitHub

Butuh `git` terpasang di komputer.

```bash
pip install "thorix-db[sqlite,fastapi] @ git+https://github.com/NadhifThoriqi/thorix-db.git"
```

Isi `[...]` sesuai kebutuhan: `sqlite`, `postgres`, `mysql`, `fastapi`, `io` (XLSX), atau `all` (semuanya).
Tanda kutip wajib, karena `[` `]` dan `@` punya arti khusus di shell.

| Tujuan | Perintah |
|---|---|
| Versi tertentu (tag, branch, atau commit) | tambahkan `@` di ujung URL: `...thorix-db.git@v0.1.0` |
| Tanpa `git` terpasang | `pip install "thorix-db[sqlite] @ https://github.com/NadhifThoriqi/thorix-db/archive/refs/heads/main.zip"` |
| Versi dependency persis yang diuji | `pip install -c https://raw.githubusercontent.com/NadhifThoriqi/thorix-db/main/constraints.txt "thorix-db[all] @ git+https://github.com/NadhifThoriqi/thorix-db.git"` |
| Dicatat di `requirements.txt` | satu baris: `thorix-db[all] @ git+https://github.com/NadhifThoriqi/thorix-db.git@v0.1.0` |
| Dicatat di `pyproject.toml` proyek lain | `dependencies = ["thorix-db[all] @ git+https://github.com/NadhifThoriqi/thorix-db.git@v0.1.0"]` |
| Memperbarui ke commit terbaru | `pip install --force-reinstall --no-deps "thorix-db @ git+https://github.com/NadhifThoriqi/thorix-db.git"` |
| Mencopot | `pip uninstall thorix-db` |

> **Memperbarui:** selama nomor versi di `pyproject.toml` masih `0.1.0`, `pip install --upgrade` biasa menganggap
> tidak ada yang baru dan **tidak** mengambil kode terbaru. Pakai `--force-reinstall --no-deps` seperti di tabel,
> atau naikkan nomor versi dan beri tag baru setiap kali ada perubahan (`git tag v0.1.1 && git push origin v0.1.1`).
> Memakai tag (`@v0.1.0`) juga menjaga proyek lain tidak ikut berubah saat Anda mengedit library.

### B. Dari folder lokal

```bash
git clone https://github.com/NadhifThoriqi/thorix-db.git
cd thorix-db
pip install -e ".[sqlite,fastapi,io]"      # pilih driver sesuai kebutuhan
pip install -e ".[postgres]"               # asyncpg
pip install -e ".[mysql]"                  # aiomysql
pip install -e ".[all,dev]"                # semuanya + alat tes
```

Mode `-e` (editable): perubahan pada kode di folder ini langsung berlaku tanpa pasang ulang.

`crud` dan `audit` tidak butuh dependency tambahan, jadi tidak ada extra `[crud]`.

**Python 3.11 – 3.14**, dengan dependency minimal sebagai berikut (juga set yang diuji, lihat `constraints.txt`):
SQLModel 0.0.51, SQLAlchemy 2.1.10, Pydantic 2.14.4, pydantic-settings 2.16.4, FastAPI 0.168.3, aiosqlite 0.22.1, asyncpg 0.32.0, aiomysql 0.3.2, openpyxl 3.1.5.
Versi ini diuji di SQLite, PostgreSQL 16, dan MariaDB 10.11 pada Python 3.11, 3.12, 3.13, dan 3.14 (CPython dengan GIL; build free-threaded `3.14t` belum diuji).

Untuk lingkungan yang bisa direproduksi: `pip install -c constraints.txt -e ".[all,dev]"`. Versi di `constraints.txt` sudah termasuk
`greenlet` (dibutuhkan SQLAlchemy untuk mode async); jangan memasang daftar versi itu tanpa `sqlalchemy[asyncio]`/`greenlet`.

> **MySQL/MariaDB:** SQLAlchemy 2.0.x tidak kompatibel dengan PyMySQL ≥ 1.2 (`ping()` kehilangan argumen `reconnect`,
> sehingga `pool_pre_ping` error di setiap koneksi). SQLAlchemy ≥ 2.1 sudah memperbaikinya, dan itu batas bawah proyek ini,
> jadi tidak ada batasan versi PyMySQL.
Extra `[io]` hanya untuk format XLSX (openpyxl); CSV/JSON selalu tersedia.

## Menjalankan

`thorix-db` adalah **library**, bukan program yang berjalan sendiri (tidak ada perintah CLI): Anda mengimpornya dari aplikasi Anda.

**1. Siapkan lingkungan** (Python 3.11+):

```bash
python -m venv .venv && source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -c constraints.txt -e ".[all,dev]"
```

**2. Jalankan contoh API** (`examples/quickstart.py`: CRUD, soft delete, audit, ekspor/impor CSV):

```bash
pip install uvicorn                                      # server ASGI; bukan dependency library
uvicorn examples.quickstart:app --reload                 # buka http://127.0.0.1:8000/docs
DATABASE_URL=postgresql://user:pass@localhost/mydb uvicorn examples.quickstart:app   # database lain
```

**3. Pakai di skrip biasa** (tanpa FastAPI):

```python
import asyncio
from sqlmodel import Field, SQLModel
from thorix_db import CRUDRepository, Database

class Hero(SQLModel, table=True):
    id: int | None = Field(default=None, primary_key=True)
    name: str = Field(max_length=100, unique=True)

class HeroIn(SQLModel):
    name: str

heroes = CRUDRepository[Hero, HeroIn, HeroIn](Hero)

async def main() -> None:
    db = Database.from_url("sqlite:///./script.db")   # atau postgresql://... / mariadb://...
    await db.check()                                  # health check: error jelas bila DB tak terjangkau
    await db.create_all()
    async with db.session() as session:               # commit otomatis; rollback bila ada exception
        await heroes.create(session, HeroIn(name="Ana"))
    async with db.session(commit=False) as session:
        page = await heroes.paginate(session)
        print([h.name for h in page.items])
    await db.dispose()

asyncio.run(main())
```

Menjalankannya dua kali menghasilkan `DuplicateError` (kolom `name` unik) — itu perilaku yang diharapkan; hapus `script.db` untuk mengulang.

**4. Jalankan tes:**

```bash
pytest -q                                                                   # SQLite
THORIX_TEST_DB_URL=postgresql://user:pass@localhost/testdb pytest -q        # PostgreSQL
THORIX_TEST_DB_URL=mariadb://user:pass@localhost/testdb pytest -q           # MariaDB/MySQL
```

## 1. dbkit — setup database 5–8 baris

```python
from typing import Annotated
from fastapi import Depends, FastAPI
from sqlmodel.ext.asyncio.session import AsyncSession
from thorix_db import Database
from thorix_db.web import install_error_handlers

db = Database.from_url("postgresql://user:pw@localhost/app")   # driver async dipilih otomatis
app = FastAPI(lifespan=db.lifespan(create_tables=True))        # health check saat start, dispose saat stop
install_error_handlers(app)
SessionDep = Annotated[AsyncSession, Depends(db.session_dep, scope="function")]  # auto-commit / auto-rollback
```

> **Penting — kapan commit terjadi.** `session_dep` melakukan commit saat dependency `yield` ditutup. Sejak FastAPI 0.118
> itu terjadi **setelah** respons dikirim (diuji 0.118.0, 0.120.0, 0.121.0, 0.168.3), sehingga error saat commit tidak sampai
> ke klien (klien tetap menerima 200) dan klien yang langsung membaca ulang bisa belum melihat datanya. Karena itu pakai
> `Depends(db.session_dep, scope="function")` (ada sejak FastAPI 0.121): commit dilakukan **sebelum** respons dikirim.

* URL boleh `postgres://`, `mariadb://`, `sqlite:///x.db`, atau driver sync (`postgresql+psycopg2://`) — otomatis jadi `asyncpg`/`aiomysql`/`aiosqlite`.
* Atau lewat environment / `.env`: `DB_URL=...` **atau** `DB_DIALECT`, `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD`, `DB_NAME`. Tambahan: `DB_POOL_SIZE`, `DB_CONNECT_RETRIES` (menunggu DB siap di docker-compose), dst. Lalu cukup `Database()`.
* SQLite: `PRAGMA foreign_keys=ON` dan WAL otomatis; `:memory:` memakai `StaticPool`. Transaksi dimulai dengan
  `BEGIN` eksplisit (resep SQLAlchemy untuk `sqlite3`), supaya SAVEPOINT pertama tidak meng-commit saat
  di-release dan rollback tetap atomik.
* Di luar FastAPI: `async with db.session() as s: ...`
* Error koneksi dirapikan dan **password disembunyikan**.

## 2. crud — repository generik

```python
from thorix_db import CRUDRepository, Page

heroes = CRUDRepository[Hero, HeroCreate, HeroUpdate](
    Hero, search_fields=["name"],
    filterable_fields=["name", "age", "team_id"], sortable_fields=["id", "name", "age"],  # whitelist klien
)

@app.get("/heroes", response_model=Page[HeroRead])
async def list_heroes(session: SessionDep, page: int = 1, size: int = 20,
                      q: str | None = None, sort: str = "-id", age__gte: int | None = None):
    client_filters = {"age__gte": age__gte} if age__gte is not None else None
    return await heroes.paginate(
        session, search=q, page=page, size=size,
        client_filters=client_filters,  # ← data dari request: HARUS lewat client_*
        client_sort=sort,
    )

@app.post("/heroes", response_model=HeroRead, status_code=201)
async def create(body: HeroCreate, session: SessionDep):
    return await heroes.create(session, body)
```

* `get`, `get_or_404`, `find`, `paginate`, `count`, `exists`, `create`, `update` (partial, `exclude_unset`), `delete`, `restore`.
* Filter: `field` atau `field__op` — `eq ne gt gte lt lte in nin like ilike contains startswith endswith isnull`. Nilai string dari query-string otomatis dikonversi sesuai tipe kolom. Sort: `"-created_at,name"`.
* **Dua jalur masukan: tepercaya vs klien.** Filter seperti `password_hash__startswith=ab` bisa dipakai klien untuk menebak isi kolom sedikit demi sedikit, tetapi kode server sendiri sah memfilter kolom apa pun (mis. mencari user berdasarkan `token`). Maka ada dua jalur, sama untuk `find`, `count`, dan `paginate`:

  | | `filters` / `sort` | `client_filters` / `client_sort` |
  |---|---|---|
  | Asal data | kode server yang tepercaya | query-string / body request |
  | Kolom yang boleh | **semua** kolom | whitelist `filterable_fields` / `sortable_fields`; tanpa whitelist: semua **kecuali** nama berisi `password`, `passwd`, `secret`, `token`, `hash`, `salt`, `api_key` |
  | Kolom/operator salah | `ValueError` (bug pemrograman → HTTP 500) | `InvalidQueryError` (HTTP 400) |
  | Nilai tak valid (mis. `age__gte=abc`) | `InvalidQueryError` | `InvalidQueryError` |

  Keduanya bisa dipakai bersamaan dan digabung dengan **AND**; `client_sort` yang terisi menggantikan `sort`/`default_sort`. Kolom terlarang dan kolom yang tidak ada memberi pesan error yang sama, jadi skema tidak bocor. `search_fields` dan `default_sort` ditentukan developer sehingga tidak dibatasi whitelist.

  ```python
  # server: boleh kolom sensitif
  rows = await users.find(session, filters={"reset_token": token}, limit=1)
  user = rows[0] if rows else None

  # digabung (AND): klien tidak bisa menimpa/melonggarkan filter dari server
  await orders.paginate(session, filters={"tenant_id": tenant.id}, client_filters=from_query)
  ```

  > **Jangan pernah meneruskan data request ke `filters=` atau `sort=`** — jalur itu tidak dibatasi apa pun. Pembatasnya adalah *nama parameter*, bukan analisis asal data.
* Model dengan `is_deleted`/`deleted_at` otomatis memakai **soft delete** (`delete(..., hard=True)` untuk permanen).
* **Error translator** (SQLite/MySQL/PostgreSQL) → `DuplicateError` 409, `ReferencedError` 409 (hapus induk yang masih dipakai), `InvalidReferenceError` 400, `NullViolationError` 400, `NotFoundError` 404. Setiap error punya `.status_code`, `.to_dict()`, dan `.detail["fields"]`.
* Repository hanya `flush`; commit dikerjakan `db.session()` / `session_dep`.
* Setiap operasi tulis (`create`, `update`, `delete`, `restore`) berjalan di dalam **SAVEPOINT**. Bila gagal
  (mis. `DuplicateError`), hanya operasi itu yang dibatalkan; pekerjaan lain di session yang sama tetap utuh,
  jadi aman menangkap error lalu melanjutkan. Catatan: objek yang gagal di-`update` menjadi *expired* (mengakses
  atributnya langsung akan error); panggil `await session.refresh(obj)` dulu sebelum membacanya lagi.

### Soft delete dan kolom unik

Data yang di-soft-delete tetap ada di tabel, sehingga `unique=True` biasa membuat nilainya **tidak bisa dipakai
ulang** (mis. email yang sudah "dihapus" ditolak dengan `duplicate_entry`). Batasi keunikan hanya pada data aktif:

```python
import sqlalchemy as sa

class Account(SoftDeleteMixin, table=True):
    __table_args__ = (
        sa.Index("uq_account_email_active", "email", unique=True,
                 sqlite_where=sa.text("is_deleted = 0"),
                 postgresql_where=sa.text("is_deleted = false")),
    )
    id: int | None = Field(default=None, primary_key=True)
    email: str = Field(max_length=100)       # jangan beri unique=True di sini
```

*Diuji di SQLite dan PostgreSQL.* MySQL/MariaDB tidak punya partial index; gunakan kolom turunan yang bernilai
`NULL` saat data dihapus (`NULL` tidak bentrok di unique index):

```python
from sqlalchemy import Column, Computed, String

active_email: str | None = Field(
    default=None,
    sa_column=Column(String(100), Computed("IF(is_deleted, NULL, email)", persisted=True), unique=True),
)
```

*Diuji di MariaDB 10.11.*

## 3. sqlio — export / import

```python
from thorix_db import export_table, import_table, stream_csv

await export_table(session, Hero, "heroes.xlsx")                       # format dari ekstensi
await export_table(session, "SELECT name, age FROM hero WHERE age > 20", "out.csv", delimiter=";")
result = await import_table(session, "siswa.csv", "siswa", create_table=True)   # buat tabel dari isi file
result = await import_table(session, upload.file, Hero, fmt="csv", on_error="skip")   # UploadFile.file
print(result.inserted, result.skipped, result.errors)
```

* Export **streaming** (cursor + potongan baris): CSV, JSON (array / NDJSON), XLSX (mode write-only). `stream_csv(...)` menghasilkan byte untuk `StreamingResponse`.
* Import membaca CSV (delimiter `,` `;` tab terdeteksi otomatis), JSON/NDJSON, XLSX, atau `list[dict]`.
* Type casting mengikuti tipe kolom: `"12"`→int, `"ya"/"true"`→bool, `2024-01-31` dan `31/01/2024`→date, kosong/`null`→`None`. Kode seperti `007` tetap string saat inferensi.
* `create_table=True`: tipe kolom diinferensi dari data (nama kolom → snake_case, `id` auto-increment bila tidak ada).
* `on_error="skip"` mencatat baris bermasalah (kolom + alasan) dengan SAVEPOINT; `"raise"` (default) berhenti dengan `ImportDataError` yang menyebut baris & kolom.
* Untuk model SQLModel, nilai `default`/`default_factory` field yang tidak ada di file ikut diisi.

## 4. audit — timestamp, soft delete, audit log

```python
from thorix_db.audit import (AuditedMixin, SoftDeleteMixin, TimestampMixin,
                             actor_context, history, select_active)

class Hero(TimestampMixin, SoftDeleteMixin, AuditedMixin, table=True):
    id: int | None = Field(default=None, primary_key=True)
    name: str

with actor_context(current_user.id):          # atau set_actor(user.id) di dependency FastAPI
    await heroes.update(session, 1, HeroUpdate(age=31))
logs = await history(session, "hero", 1)      # create/update/soft_delete/restore/delete
```

* Baris `audit_log` ditulis **dalam transaksi yang sama** (ikut rollback bila gagal). `old_data`/`new_data` berisi kolom yang berubah (update) atau snapshot penuh (create/delete).
* Datetime disimpan UTC dan dibaca sebagai **aware UTC** (tipe `UTCDateTime`) di semua database.
* `select_active(Model)` / `active(Model)` menyembunyikan data soft-deleted di query manual.
* Mengimpor `thorix_db.audit` mendaftarkan tabel `audit_log` ke `SQLModel.metadata` — jadi modul ini sengaja tidak diimpor otomatis.

## Catatan

* **Streaming di FastAPI**: kapan dependency `yield` ditutup dijelaskan di bagian dbkit; dengan `scope="function"` session sudah ditutup sebelum body streaming berjalan. Untuk `StreamingResponse`, selalu buka session di dalam generator Anda (`async with db.session(commit=False) as s: ...`).
* **Import memakai Core insert** (cepat), sehingga tidak memicu audit log ORM.
* Input `source` string SQL mentah di `export_table` adalah tanggung jawab Anda — jangan isi dari input pengguna.

## Tes

```bash
pytest                                                              # SQLite
THORIX_TEST_DB_URL=postgresql://u:p@127.0.0.1/db  pytest            # PostgreSQL
THORIX_TEST_DB_URL=mariadb://u:p@127.0.0.1/db     pytest            # MariaDB/MySQL (database harus kosong/khusus tes)
pyright src                                                         # strict mode
```