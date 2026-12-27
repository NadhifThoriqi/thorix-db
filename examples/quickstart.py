"""Contoh aplikasi FastAPI memakai thorix-db: CRUD, soft delete, audit log, ekspor/impor CSV.

Jalankan dari folder proyek::

    pip install uvicorn                                  # server ASGI (bukan dependency library)
    uvicorn examples.quickstart:app --reload             # lalu buka http://127.0.0.1:8000/docs

Ganti database lewat environment variable, mis.::

    DATABASE_URL=postgresql://user:pass@localhost/mydb uvicorn examples.quickstart:app
"""

# =============================================================================
# PETA BELAJAR (baca dari atas ke bawah)
#   Alur request: klien -> endpoint FastAPI -> dependency (session, actor)
#                 -> repository -> database
#
#   Sintaks yang mungkin baru:
#   - int | None          : nilainya int ATAU None (sama dengan Optional[int])
#   - async def / await   : fungsi asinkron; `await` menunggu I/O tanpa memblokir server
#   - async for / yield   : generator asinkron, menghasilkan data sedikit demi sedikit
#   - @app.get("/x")      : decorator; mendaftarkan fungsi di bawahnya sebagai endpoint
#   - Nama[Tipe]          : generic, "Nama yang berisi/bekerja dengan Tipe"
#   - Annotated[T, info]  : tipe T ditambah informasi tambahan
# =============================================================================

import io
import os
from collections.abc import AsyncIterator
from typing import Annotated, Any

from fastapi import Depends, FastAPI, Header, Request, Response
from fastapi.responses import StreamingResponse
from sqlmodel import Field, SQLModel
from sqlmodel.ext.asyncio.session import AsyncSession

from thorix_db import CRUDRepository, Database, ImportResult, Page, import_table, stream_csv
from thorix_db.audit import AuditedMixin, SoftDeleteMixin, TimestampMixin, history, set_actor
from thorix_db.web import install_error_handlers


# 1) Model: mixin memberi created_at/updated_at, soft delete, dan audit log otomatis
class Hero(TimestampMixin, SoftDeleteMixin, AuditedMixin, table=True):
    """Tabel "hero".

    MENGAPA ADA TIGA KELAS INDUK? Ini multiple inheritance. Tiap "mixin" adalah
    kelas kecil yang menyumbang satu kemampuan, lalu Hero menggabungkannya:

        TimestampMixin   -> kolom created_at, updated_at
        SoftDeleteMixin  -> kolom is_deleted, deleted_at; method soft_delete(), restore()
        AuditedMixin     -> tidak menambah kolom; hanya penanda "catat perubahan saya"

    Ketiganya turunan SQLModel, jadi Hero tetap sebuah SQLModel. Hasilnya tabel
    dengan 7 kolom: 3 ditulis di sini, 4 datang dari mixin. Cukup pakai mixin yang
    dibutuhkan, misalnya `class Kota(TimestampMixin, table=True)`.

    table=True  : kelas ini menjadi tabel database, bukan sekadar skema data.
    id          : boleh None karena nilainya baru diisi database saat disimpan.
    unique=True : nama tidak boleh kembar. Baris yang di-soft delete masih ada di
                  tabel, jadi namanya TETAP tidak bisa dipakai lagi.
    """
    id: int | None = Field(default=None, primary_key=True)
    name: str = Field(max_length=100, unique=True)
    age: int | None = None


class HeroCreate(SQLModel):
    """Data yang boleh dikirim klien saat MEMBUAT hero (body POST).

    Sengaja tanpa id, created_at, dan is_deleted: itu diatur server, bukan klien.
    `name: str` wajib diisi; `age` opsional karena punya nilai default None.
    """
    name: str
    age: int | None = None


class HeroUpdate(SQLModel):
    """Data untuk MENGUBAH hero (body PATCH). Semua field opsional.

    Hanya field yang benar-benar dikirim yang diubah. {"age": 30} tidak menyentuh name.
    """
    name: str | None = None
    age: int | None = None


class HeroRead(SQLModel):
    """Bentuk data yang DIKEMBALIKAN ke klien (dipakai di response_model).

    Field di luar daftar ini (mis. is_deleted) tidak ikut terkirim.
    """
    id: int
    name: str
    age: int | None


# 2) Database + app (health check saat start, tabel dibuat, engine ditutup saat stop)
# Database  : satu objek berisi koneksi (engine) dan pembuat session.
# from_url  : classmethod, cara alternatif membuat objek (dipanggil lewat nama kelas).
# lifespan  : kode yang jalan saat server start (cek koneksi, buat tabel) dan stop.
db = Database.from_url(os.environ.get("DATABASE_URL", "sqlite:///./app.db"))
app = FastAPI(title="thorix-db quickstart", lifespan=db.lifespan(create_tables=True))
install_error_handlers(app)  # DuplicateError -> 409, NotFoundError -> 404, dst.
# APA ITU SessionDep? Sebuah ALIAS TIPE supaya tidak menulis hal yang sama berulang.
#
#   Annotated[AsyncSession, Depends(...)]
#             ^ tipenya     ^ petunjuk untuk FastAPI: cara mendapatkan nilainya
#
# Jadi `session: SessionDep` sama dengan menulis:
#   session: AsyncSession = Depends(db.session_dep, scope="function")
#
# Bedanya dengan cast(): cast hanya memberi tahu type checker "anggap ini bertipe X"
# dan tidak melakukan apa-apa saat program jalan. Informasi di dalam Annotated
# justru DIBACA FastAPI saat program jalan.
#
# Depends     : dependency injection. FastAPI yang memanggil session_dep, bukan kita.
#               session_dep membuka session, commit jika sukses, rollback jika error.
# scope=...   : "function" berarti commit dilakukan setelah endpoint selesai tetapi
#               SEBELUM respons dikirim, sehingga klien tidak menerima "sukses"
#               untuk data yang ternyata gagal disimpan.
SessionDep = Annotated[AsyncSession, Depends(db.session_dep, scope="function")]  # commit sebelum respons


async def actor(x_user: Annotated[str | None, Header()] = None) -> None:
    """Dependency: mencatat SIAPA pelaku perubahan.

    Header() menyuruh FastAPI mengambil x_user dari header HTTP "X-User".
    set_actor menyimpannya untuk request ini, lalu audit log memakainya.

    Catatan: header ini bisa diisi siapa saja. Di aplikasi sungguhan, ambil identitas
    dari hasil autentikasi (mis. token login).
    """
    set_actor(x_user)  # pelaku perubahan -> kolom actor_id di audit_log


# 3) Repository: whitelist kolom yang boleh difilter/di-sort KLIEN
# APA ITU CRUDRepository[Hero, HeroCreate, HeroUpdate](...)?
#
#   CRUDRepository[...]  -> [ ] mengisi "parameter tipe" (generic)
#   (...)                -> ( ) membuat objeknya, seperti NamaKelas(...) biasa
#
# Urutannya: [model tabel, skema create, skema update]. Sama idenya dengan list[int].
# Gunanya untuk editor dan type checker: mereka tahu heroes.get() mengembalikan
# Hero dan heroes.create() menerima HeroCreate. Saat program jalan, model yang
# benar-benar dipakai adalah argumen pertama di dalam ( ), yaitu Hero.
#
# Repository = kumpulan operasi database siap pakai (create, get, update, delete,
# paginate, dll.) sehingga tidak perlu menulis query berulang untuk tiap tabel.
#
#   search_fields     : kolom yang dicari oleh parameter ?q=
#   filterable_fields : kolom yang boleh difilter klien
#   sortable_fields   : kolom yang boleh dipakai klien untuk mengurutkan
heroes = CRUDRepository[Hero, HeroCreate, HeroUpdate](
    Hero,
    search_fields=["name"],
    filterable_fields=["name", "age"],
    sortable_fields=["id", "name", "age"],
)


@app.get("/heroes", response_model=Page[HeroRead])
async def list_heroes(
    session: SessionDep,
    page: int = 1,
    size: int = 20,
    q: str | None = None,
    sort: str = "-id",
    age__gte: int | None = None,
):
    """GET /heroes : daftar hero per halaman.

    Parameter fungsi yang bukan bagian path otomatis menjadi query string:
        /heroes?page=2&size=10&q=man&sort=-age&age__gte=18

    sort="-id"      : tanda minus berarti menurun (terbaru dulu).
    age__gte        : "age greater than or equal", umur >= nilai ini.
    Page[HeroRead]  : generic lagi; respons berisi items (list HeroRead), total,
                      page, size, pages, has_next, has_prev.
    """
    client_filters = {"age__gte": age__gte} if age__gte is not None else None
    # Data dari request HARUS lewat client_filters/client_sort (dibatasi whitelist).
    return await heroes.paginate(
        session, search=q, page=page, size=size, client_filters=client_filters, client_sort=sort
    )


@app.post("/heroes", response_model=HeroRead, status_code=201, dependencies=[Depends(actor)])
async def create_hero(body: HeroCreate, session: SessionDep):
    """POST /heroes : membuat hero baru, status 201 (Created).

    body           : JSON dari klien, otomatis divalidasi sesuai HeroCreate.
    dependencies=  : dependency yang dijalankan tetapi hasilnya tidak dipakai.
    Nama kembar menghasilkan 409 (lihat install_error_handlers).
    """
    return await heroes.create(session, body)


@app.get("/heroes/{hero_id}", response_model=HeroRead)
async def get_hero(hero_id: int, session: SessionDep):
    """GET /heroes/{hero_id} : ambil satu hero.

    {hero_id} di URL dikirim ke parameter bernama sama dan diubah menjadi int.
    """
    return await heroes.get_or_404(session, hero_id)  # tidak ada / soft-deleted -> 404


@app.patch("/heroes/{hero_id}", response_model=HeroRead, dependencies=[Depends(actor)])
async def update_hero(hero_id: int, body: HeroUpdate, session: SessionDep):
    """PATCH /heroes/{hero_id} : ubah sebagian data (hanya field yang dikirim).
    """
    return await heroes.update(session, hero_id, body)  # partial update


@app.delete("/heroes/{hero_id}", status_code=204, dependencies=[Depends(actor)])
async def delete_hero(hero_id: int, session: SessionDep) -> Response:
    """DELETE /heroes/{hero_id} : soft delete.

    Baris tidak benar-benar dihapus, hanya ditandai is_deleted=True.
    204 berarti sukses tanpa isi respons.
    """
    await heroes.delete(session, hero_id)  # soft delete (model punya SoftDeleteMixin)
    return Response(status_code=204)


@app.get("/heroes/{hero_id}/history")
async def hero_history(hero_id: int, session: SessionDep) -> list[Any]:
    """Riwayat perubahan satu hero dari tabel audit_log.

    [... for g in logs] adalah list comprehension: membuat satu dict per catatan.
    list[Any] berarti list dengan isi bertipe apa saja.
    """
    logs = await history(session, "hero", hero_id)
    return [{"action": g.action, "actor": g.actor_id, "new": g.new_data} for g in logs]


# 4) Ekspor CSV streaming: session dibuka DI DALAM generator
@app.get("/heroes.csv")
async def export_heroes() -> StreamingResponse:
    """Unduh semua hero aktif sebagai CSV, dikirim bertahap (streaming).

    body() adalah fungsi di dalam fungsi, sekaligus generator asinkron: tiap `yield`
    mengirim satu potongan, jadi seluruh data tidak perlu ditampung di memori.

    Session dibuka di dalam body() karena datanya dibaca SAAT respons dikirim,
    yaitu setelah export_heroes() selesai. commit=False karena hanya membaca.
    """
    async def body() -> AsyncIterator[bytes]:
        async with db.session(commit=False) as s:
            sql = "SELECT id, name, age FROM hero WHERE is_deleted = false ORDER BY id"
            async for chunk in stream_csv(s, sql):
                yield chunk

    return StreamingResponse(body(), media_type="text/csv")


# 5) Impor CSV: baris bermasalah dilewati dan dilaporkan
@app.post("/heroes/import")
async def import_heroes(request: Request, session: SessionDep) -> dict[str, object]:
    """Impor hero dari body request berupa teks CSV mentah (bukan upload form).

    io.BytesIO   : membungkus bytes agar bisa dibaca seperti file.
    on_error     : "skip" melewati baris bermasalah dan melaporkannya.
    res: ImportResult : type hint pada variabel, hanya untuk pembaca/type checker.

    Perhatikan: impor memakai insert langsung (tanpa ORM), jadi TIDAK tercatat
    di audit_log.
    """
    res: ImportResult = await import_table(
        session, io.BytesIO(await request.body()), Hero, fmt="csv", on_error="skip"
    )
    return {"inserted": res.inserted, "skipped": res.skipped, "errors": [str(e) for e in res.errors]}