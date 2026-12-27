from __future__ import annotations

import inspect
import json
import os
from collections.abc import AsyncIterator
from datetime import date
from pathlib import Path

import httpx
import pytest
from fastapi import Depends, FastAPI
import sqlalchemy as sa
from sqlalchemy import inspect as sa_inspect
from sqlalchemy import text
from sqlmodel import Field, SQLModel
from sqlmodel.ext.asyncio.session import AsyncSession

from thorix_db import (
    CRUDRepository,
    Database,
    DatabaseConnectionError,
    DuplicateError,
    ImportDataError,
    InvalidQueryError,
    InvalidReferenceError,
    NotFoundError,
    ReferencedError,
    export_table,
    import_table,
    normalize_url,
    stream_csv,
)
from thorix_db.audit import (
    AuditedMixin,
    AuditLog,
    SoftDeleteMixin,
    TimestampMixin,
    actor_context,
    history,
    select_active,
)
from thorix_db.web import install_error_handlers


class Team(SQLModel, table=True):
    id: int | None = Field(default=None, primary_key=True)
    name: str = Field(unique=True, index=True, max_length=50)


class Hero(TimestampMixin, SoftDeleteMixin, AuditedMixin, table=True):
    id: int | None = Field(default=None, primary_key=True)
    name: str = Field(max_length=50)
    age: int | None = None
    team_id: int | None = Field(default=None, foreign_key="team.id")


class Member(SQLModel, table=True):
    id: int | None = Field(default=None, primary_key=True)
    email: str = Field(max_length=100)
    password_hash: str = Field(max_length=100)
    note: str | None = Field(default=None, max_length=100)


class MemberIn(SQLModel):
    email: str
    password_hash: str


class TeamIn(SQLModel):
    name: str


class HeroIn(SQLModel):
    name: str
    age: int | None = None
    team_id: int | None = None


class HeroPatch(SQLModel):
    name: str | None = None
    age: int | None = None


class Account(SoftDeleteMixin, table=True):
    """Resep: email unik hanya di antara data AKTIF, sehingga bisa dipakai ulang setelah soft delete."""

    __table_args__ = (
        sa.Index(
            "uq_account_email_active",
            "email",
            unique=True,
            sqlite_where=sa.text("is_deleted = 0"),
            postgresql_where=sa.text("is_deleted = false"),
        ),
    )

    id: int | None = Field(default=None, primary_key=True)
    email: str = Field(max_length=100)


class AccountIn(SQLModel):
    email: str


# Jalankan di engine lain:  THORIX_TEST_DB_URL=postgresql://u:p@host/db pytest
EXTERNAL_URL = os.environ.get("THORIX_TEST_DB_URL")


@pytest.fixture
async def db(tmp_path: Path) -> AsyncIterator[Database]:
    database = Database.from_url(EXTERNAL_URL or f"sqlite:///{tmp_path / 't.db'}")
    await database.check()
    async with database.engine.begin() as conn:  # mulai dari kondisi bersih
        await conn.execute(text("DROP TABLE IF EXISTS siswa, copy_x, copy_j") if database.dialect != "sqlite" else text("SELECT 1"))
        await conn.run_sync(SQLModel.metadata.drop_all)
    await database.create_all()
    yield database
    if EXTERNAL_URL:
        async with database.engine.begin() as conn:
            await conn.execute(text("DROP TABLE IF EXISTS siswa, copy_x, copy_j") if database.dialect != "sqlite" else text("SELECT 1"))
            await conn.run_sync(SQLModel.metadata.drop_all)
    await database.dispose()


teams = CRUDRepository[Team, TeamIn, TeamIn](Team)
accounts = CRUDRepository[Account, AccountIn, AccountIn](Account)
heroes = CRUDRepository[Hero, HeroIn, HeroPatch](Hero, search_fields=["name"])
members = CRUDRepository[Member, MemberIn, MemberIn](Member)
members_strict = CRUDRepository[Member, MemberIn, MemberIn](
    Member, filterable_fields=["email"], sortable_fields=["id"]
)


# ------------------------------------------------------------------------- dbkit
def test_normalize_url() -> None:
    assert normalize_url("postgres://u:p@h/db").drivername == "postgresql+asyncpg"
    assert normalize_url("mariadb://u:p@h/db").drivername == "mysql+aiomysql"
    assert normalize_url("postgresql+psycopg2://u@h/db").drivername == "postgresql+asyncpg"
    assert normalize_url("sqlite:///x.db").drivername == "sqlite+aiosqlite"


async def test_session_commit_and_rollback(db: Database) -> None:
    async with db.session() as s:
        await teams.create(s, TeamIn(name="A"))
    with pytest.raises(RuntimeError):
        async with db.session() as s:
            await teams.create(s, TeamIn(name="B"))
            raise RuntimeError("boom")
    async with db.session(commit=False) as s:
        assert await teams.count(s) == 1


async def test_friendly_connection_error() -> None:
    bad = Database.from_url("postgresql://user:secret@127.0.0.1:1/nodb", connect_timeout=1)
    with pytest.raises(DatabaseConnectionError) as ei:
        await bad.check()
    assert "secret" not in str(ei.value) and "127.0.0.1" in str(ei.value)


@pytest.mark.skipif(EXTERNAL_URL is not None, reason="khusus SQLite")
async def test_sqlite_foreign_keys_enabled(db: Database) -> None:
    async with db.session(commit=False) as s:
        assert (await s.exec(text("PRAGMA foreign_keys"))).scalar_one() == 1  # type: ignore[call-overload]


# -------------------------------------------------------------------------- crud
async def test_crud_flow(db: Database) -> None:
    async with db.session() as s:
        t = await teams.create(s, TeamIn(name="Avengers"))
        for n, a in [("Ann", 30), ("Bob", 25), ("Cy", 41), ("Dee", None)]:
            await heroes.create(s, HeroIn(name=n, age=a, team_id=t.id))

    async with db.session() as s:
        page = await heroes.paginate(s, size=3, sort="-age")
        assert (page.total, page.pages, page.has_next, len(page.items)) == (4, 2, True, 3)
        assert [h.name for h in (await heroes.paginate(s, filters={"age__gte": "30"}, sort="age")).items] == ["Ann", "Cy"]
        assert (await heroes.paginate(s, search="an")).total == 1
        assert (await heroes.paginate(s, filters={"age__isnull": "true"})).total == 1
        assert (await heroes.paginate(s, filters={"name__in": "Ann,Bob"})).total == 2
        with pytest.raises(InvalidQueryError):
            await heroes.paginate(s, client_filters={"nope": 1})
        with pytest.raises(InvalidQueryError):
            await heroes.paginate(s, client_filters={"age__gte": "abc"})

        ann = (await heroes.find(s, filters={"name": "Ann"}))[0]
        upd = await heroes.update(s, ann.id, HeroPatch(age=31))
        assert (upd.age, upd.name) == (31, "Ann")  # partial update tidak menimpa name

    async with db.session() as s:
        await heroes.delete(s, ann.id)  # soft
    async with db.session() as s:
        assert await heroes.get(s, ann.id) is None
        assert await heroes.get(s, ann.id, include_deleted=True) is not None
        assert len((await s.exec(select_active(Hero))).all()) == 3
        await heroes.restore(s, ann.id)
        assert await heroes.exists(s, ann.id)
        with pytest.raises(NotFoundError):
            await heroes.get_or_404(s, 9999)


async def test_error_translation(db: Database) -> None:
    async with db.session() as s:
        t = await teams.create(s, TeamIn(name="X"))
        await heroes.create(s, HeroIn(name="h", team_id=t.id))
    async with db.session() as s:
        with pytest.raises(DuplicateError) as ei:
            await teams.create(s, TeamIn(name="X"))
        assert ei.value.status_code == 409 and ei.value.detail["fields"]
        if db.dialect != "mysql":  # MySQL melaporkan nama index, bukan nama kolom
            assert ei.value.detail["fields"] == ["name"]
        await s.rollback()
        with pytest.raises(InvalidReferenceError):
            await heroes.create(s, HeroIn(name="z", team_id=999))
        with pytest.raises(ReferencedError):
            await teams.delete(s, t.id)


# ------------------------------------------------------------------------- audit
async def test_audit_log(db: Database) -> None:
    with actor_context("user-7"):
        async with db.session() as s:
            h = await heroes.create(s, HeroIn(name="Zed", age=20))
        async with db.session() as s:
            await heroes.update(s, h.id, HeroPatch(age=21))
        async with db.session() as s:
            await heroes.delete(s, h.id)  # soft
        async with db.session() as s:
            await heroes.delete(s, h.id, hard=True)
    async with db.session(commit=False) as s:
        logs = await history(s, "hero", h.id or 0)
    assert [log.action for log in logs] == ["create", "update", "soft_delete", "delete"]
    assert all(log.actor_id == "user-7" for log in logs)
    assert logs[1].old_data == {"age": 20} and logs[1].new_data == {"age": 21}
    assert logs[0].new_data and logs[0].new_data["name"] == "Zed"
    assert "updated_at" not in logs[0].new_data


async def test_audit_rolled_back_with_transaction(db: Database) -> None:
    with pytest.raises(RuntimeError):
        async with db.session() as s:
            await heroes.create(s, HeroIn(name="Ghost"))
            raise RuntimeError
    async with db.session(commit=False) as s:
        assert (await s.exec(text("SELECT count(*) FROM audit_log"))).scalar_one() == 0  # type: ignore[call-overload]


# -------------------------------------------------------------------------- sqlio
async def _seed(db: Database) -> None:
    async with db.session() as s:
        t = await teams.create(s, TeamIn(name="T"))
        await heroes.create(s, HeroIn(name='Ann "A", Jr', age=30, team_id=t.id))
        await heroes.create(s, HeroIn(name="Bob", age=None, team_id=t.id))


async def test_export_formats(db: Database, tmp_path: Path) -> None:
    await _seed(db)
    async with db.session(commit=False) as s:
        assert await export_table(s, Hero, tmp_path / "h.csv") == 2
        assert await export_table(s, "hero", tmp_path / "h.json") == 2
        assert await export_table(s, "SELECT name, age FROM hero ORDER BY id", tmp_path / "h.xlsx") == 2
        chunks = [c async for c in stream_csv(s, "hero", chunk_size=1)]
    csv_text = (tmp_path / "h.csv").read_text()
    assert "id" in csv_text.splitlines()[0].split(",") and '"Ann ""A"", Jr"' in csv_text
    assert len(chunks) >= 3
    data = json.loads((tmp_path / "h.json").read_text())
    assert data[1]["age"] is None and data[0]["name"] == 'Ann "A", Jr'

    from openpyxl import load_workbook

    ws = load_workbook(tmp_path / "h.xlsx").active
    assert ws is not None
    assert [list(r) for r in ws.iter_rows(values_only=True)] == [["name", "age"], ['Ann "A", Jr', 30], ["Bob", None]]


async def test_import_autocreate_and_casting(db: Database) -> None:
    csv_data = (
        "Nama Siswa;Umur;Tgl Lahir;Aktif;Nilai;NIS\n"
        "Budi;17;31/01/2008;ya;88,5;007\n".replace("88,5", "88.5")
        + "Sari;18;2007-05-02;tidak;90;012\n"
        + "Eko;;;;;\n"
    ).encode()
    async with db.session() as s:
        res = await import_table(s, csv_data, "siswa", create_table=True)
    assert (res.inserted, res.created_table) == (3, True)
    async with db.session(commit=False) as s:
        rows = (await s.exec(text("SELECT nama_siswa, umur, tgl_lahir, aktif, nilai, nis FROM siswa ORDER BY id"))).all()  # type: ignore[call-overload]
    async with db.engine.connect() as conn:
        cols = {c["name"]: c["type"] for c in await conn.run_sync(lambda sc: sa_inspect(sc).get_columns("siswa"))}
    assert rows[0][:2] == ("Budi", 17) and str(rows[0][2]) == "2008-01-31" and rows[0][3] in (1, True)
    assert rows[1][3] in (0, False) and rows[0][5] == "007"  # NIS tetap string
    assert rows[2][1:] == (None,) * 5
    assert isinstance(cols["umur"], sa.Integer) and isinstance(cols["tgl_lahir"], sa.Date)
    assert isinstance(cols["nilai"], sa.Float) and isinstance(cols["nis"], sa.String)


async def test_import_into_model_with_defaults_and_errors(db: Database) -> None:
    payload = [{"name": "A", "age": "10"}, {"name": "B", "age": "x"}, {"name": "C", "age": 12.0}]
    async with db.session() as s:
        with pytest.raises(ImportDataError) as ei:
            await import_table(s, payload, Hero)
        assert ei.value.detail["row"] == 2 and ei.value.detail["column"] == "age"
    async with db.session() as s:
        res = await import_table(s, payload, Hero, on_error="skip")
    assert (res.inserted, res.skipped, res.errors[0].row) == (2, 1, 2)
    async with db.session(commit=False) as s:
        got = await heroes.find(s, sort="name")
    assert [h.name for h in got] == ["A", "C"] and got[0].created_at is not None  # default_factory terisi


async def test_import_skip_db_errors_with_savepoints(db: Database) -> None:
    async with db.session() as s:
        res = await import_table(
            s, [{"name": "a"}, {"name": "b"}, {"name": "a"}, {"name": "c"}], Team, on_error="skip"
        )
    assert (res.inserted, res.skipped) == (3, 1) and "duplikat" in res.errors[0].message.lower()


async def test_export_import_roundtrip_json_xlsx(db: Database, tmp_path: Path) -> None:
    await _seed(db)
    async with db.session(commit=False) as s:
        await export_table(s, "SELECT name, age FROM hero ORDER BY id", tmp_path / "r.xlsx")
        await export_table(s, "SELECT name, age FROM hero ORDER BY id", tmp_path / "r.json", ndjson=True)
    async with db.session() as s:
        a = await import_table(s, tmp_path / "r.xlsx", "copy_x", create_table=True)
        b = await import_table(s, tmp_path / "r.json", "copy_j", create_table=True)
    assert (a.inserted, b.inserted) == (2, 2)


# ------------------------------------------------------------------------ fastapi
async def test_fastapi_integration(tmp_path: Path) -> None:
    database = Database.from_url(f"sqlite:///{tmp_path / 'api.db'}")
    app = FastAPI(lifespan=database.lifespan(create_tables=True))
    install_error_handlers(app)
    dep = Depends(database.session_dep)

    @app.post("/teams", status_code=201)
    async def create_team(body: TeamIn, session: AsyncSession = dep) -> dict[str, object]:
        t = await teams.create(session, body)
        return {"id": t.id, "name": t.name}

    @app.get("/teams/{tid}")
    async def get_team(tid: int, session: AsyncSession = dep) -> dict[str, object]:
        t = await teams.get_or_404(session, tid)
        return {"id": t.id, "name": t.name}

    async with app.router.lifespan_context(app):
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as c:
            assert (await c.post("/teams", json={"name": "N"})).status_code == 201
            dup = await c.post("/teams", json={"name": "N"})
            assert dup.status_code == 409 and dup.json()["error"] == "duplicate_entry"
            assert (await c.get("/teams/1")).json()["name"] == "N"
            nf = await c.get("/teams/99")
            assert nf.status_code == 404 and nf.json()["error"] == "not_found"


# ------------------------------------------------- SAVEPOINT & atomisitas transaksi
async def test_repo_error_does_not_discard_other_work(db: Database) -> None:
    """Error repository yang ditangkap pemanggil hanya membatalkan operasi yang gagal."""
    async with db.session() as s:
        await teams.create(s, TeamIn(name="keep"))
        with pytest.raises(DuplicateError):
            await teams.create(s, TeamIn(name="keep"))
        other = await teams.create(s, TeamIn(name="other"))
        with pytest.raises(DuplicateError):
            await teams.update(s, other.id, TeamIn(name="keep"))
        await teams.create(s, TeamIn(name="after"))  # session masih sehat setelah dua error
    async with db.session(commit=False) as s:
        names = sorted(t.name for t in await teams.find(s))
    assert names == ["after", "keep", "other"]


async def test_rollback_undoes_work_even_after_savepoint(db: Database) -> None:
    """Regresi SQLite: SAVEPOINT pertama dalam transaksi tidak boleh meng-commit saat di-release."""
    with pytest.raises(RuntimeError):
        async with db.session() as s:
            async with s.begin_nested():
                await teams.create(s, TeamIn(name="ghost"))
            raise RuntimeError("boom")
    async with db.session(commit=False) as s:
        assert await teams.count(s) == 0


async def test_import_skip_is_atomic_with_outer_transaction(db: Database) -> None:
    with pytest.raises(RuntimeError):
        async with db.session() as s:
            res = await import_table(s, [{"name": "a"}, {"name": "a"}], Team, on_error="skip")
            assert (res.inserted, res.skipped) == (1, 1)
            raise RuntimeError("boom")
    async with db.session(commit=False) as s:
        assert await teams.count(s) == 0


# -------------------------------------------------------- soft delete + unique (resep)
async def test_soft_delete_unique_recipe(db: Database) -> None:
    if db.dialect == "mysql":
        pytest.skip("MySQL/MariaDB tidak punya partial index; lihat README untuk alternatifnya.")
    async with db.session() as s:
        old = await accounts.create(s, AccountIn(email="a@x"))
    async with db.session() as s:
        await accounts.delete(s, old.id)  # soft delete
    async with db.session() as s:
        new = await accounts.create(s, AccountIn(email="a@x"))  # boleh: yang lama sudah non-aktif
        assert new.id != old.id
    async with db.session() as s:
        with pytest.raises(DuplicateError):  # dua data AKTIF dengan email sama tetap ditolak
            await accounts.create(s, AccountIn(email="a@x"))


# ------------------------------------------------- FastAPI: kapan dependency di-commit
async def test_session_dep_function_scope_commits_before_response(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if "scope" not in inspect.signature(Depends).parameters:
        pytest.skip("FastAPI ini belum mendukung Depends(scope=...).")
    database = Database.from_url(f"sqlite:///{tmp_path / 'order.db'}")
    app = FastAPI(lifespan=database.lifespan(create_tables=True))
    events: list[str] = []
    original_commit = AsyncSession.commit

    async def spy(self: AsyncSession) -> None:
        events.append("commit")
        await original_commit(self)

    monkeypatch.setattr(AsyncSession, "commit", spy)
    dep = Depends(database.session_dep, scope="function")

    @app.post("/teams", status_code=201)
    async def create_team(body: TeamIn, session: AsyncSession = dep) -> dict[str, str]:
        await teams.create(session, body)
        return {"ok": "1"}

    async def asgi(scope: dict[str, object], receive: object, send: object) -> None:
        async def wrapped(message: dict[str, object]) -> None:
            if message["type"] == "http.response.start":
                events.append("response-start")
            await send(message)  # type: ignore[operator]

        await app(scope, receive, wrapped)  # type: ignore[arg-type]

    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=asgi)  # type: ignore[arg-type]
        async with httpx.AsyncClient(transport=transport, base_url="http://t") as c:
            assert (await c.post("/teams", json={"name": "N"})).status_code == 201
    assert events.index("commit") < events.index("response-start")


# ----------------------------------------------- filters (tepercaya) vs client_filters (klien)
async def test_client_input_cannot_touch_sensitive_columns(db: Database) -> None:
    async with db.session() as s:
        await members.create(s, MemberIn(email="a@x", password_hash="abc123"))
    async with db.session(commit=False) as s:
        for bad in ({"password_hash__startswith": "ab"}, {"password_hash": "abc123"}):
            with pytest.raises(InvalidQueryError):
                await members.paginate(s, client_filters=bad)
            with pytest.raises(InvalidQueryError):
                await members.find(s, client_filters=bad)
            with pytest.raises(InvalidQueryError):
                await members.count(s, client_filters=bad)
        with pytest.raises(InvalidQueryError):
            await members.paginate(s, client_sort="password_hash")
        with pytest.raises(InvalidQueryError):
            await members.find(s, client_sort="-password_hash")
        # kolom terlarang vs kolom tak ada: pesan identik (skema tidak bocor)
        with pytest.raises(InvalidQueryError) as hidden:
            await members.paginate(s, client_filters={"password_hash": "x"})
        with pytest.raises(InvalidQueryError) as missing:
            await members.paginate(s, client_filters={"nope": "x"})
        assert str(hidden.value).replace("password_hash", "?") == str(missing.value).replace("nope", "?")
        assert (await members.paginate(s, client_filters={"email": "a@x"})).total == 1


async def test_trusted_server_code_may_filter_and_sort_any_column(db: Database) -> None:
    async with db.session() as s:
        await members.create(s, MemberIn(email="a@x", password_hash="abc123"))
        await members.create(s, MemberIn(email="b@x", password_hash="zzz999"))
    async with db.session(commit=False) as s:
        assert (await members.paginate(s, filters={"password_hash": "abc123"})).total == 1
        assert await members.count(s, filters={"password_hash__startswith": "zz"}) == 1
        got = await members.find(s, sort="-password_hash")
        assert [m.email for m in got] == ["b@x", "a@x"]
        # whitelist hanya membatasi jalur klien, bukan jalur server
        assert (await members_strict.paginate(s, filters={"note__isnull": True})).total == 2
        with pytest.raises(InvalidQueryError):
            await members_strict.paginate(s, client_filters={"note__isnull": True})


async def test_trusted_typos_are_programming_errors_not_400(db: Database) -> None:
    async with db.session(commit=False) as s:
        with pytest.raises(ValueError, match="nope"):
            await members.find(s, filters={"nope": 1})
        with pytest.raises(ValueError, match="zzz"):
            await members.find(s, filters={"email__zzz": 1})
        with pytest.raises(ValueError, match="nope"):
            await members.find(s, sort="nope")
        # ...sedangkan di jalur klien selalu InvalidQueryError (400), tidak pernah ValueError
        with pytest.raises(InvalidQueryError):
            await members.find(s, client_filters={"email__zzz": 1})


async def test_combined_filters_and_client_sort_precedence(db: Database) -> None:
    async with db.session() as s:
        for name, age in [("a", 10), ("b", 20), ("c", 30), ("d", 40)]:
            await heroes.create(s, HeroIn(name=name, age=age))
    async with db.session(commit=False) as s:
        # AND: server membatasi age>=20, klien membatasi age<=30
        got = await heroes.find(s, filters={"age__gte": 20}, client_filters={"age__lte": 30}, sort="name")
        assert [h.name for h in got] == ["b", "c"]
        # client_sort menggantikan sort; client_sort kosong jatuh kembali ke sort
        assert [h.name for h in await heroes.find(s, sort="name", client_sort="-age")] == ["d", "c", "b", "a"]
        assert [h.name for h in await heroes.find(s, sort="-name", client_sort="")] == ["d", "c", "b", "a"]
        assert await heroes.count(s, filters={"age__gte": 20}, client_filters={"age__lte": 30}) == 2


def test_misconfigured_whitelist_is_a_value_error() -> None:
    with pytest.raises(ValueError, match="ghost"):
        CRUDRepository[Member, MemberIn, MemberIn](Member, filterable_fields=["ghost"])
    with pytest.raises(ValueError, match="ghost"):
        CRUDRepository[Member, MemberIn, MemberIn](Member, search_fields=["ghost"])


async def test_explicit_client_whitelist(db: Database) -> None:
    async with db.session() as s:
        await members_strict.create(s, MemberIn(email="a@x", password_hash="h"))
    async with db.session(commit=False) as s:
        got = await members_strict.paginate(
            s, client_filters={"email__contains": "a"}, client_sort="-id"
        )
        assert got.total == 1
        with pytest.raises(InvalidQueryError):  # 'note' ada, tapi di luar whitelist
            await members_strict.paginate(s, client_filters={"note": "x"})
        with pytest.raises(InvalidQueryError):
            await members_strict.paginate(s, client_sort="email")


async def test_client_filters_cannot_override_server_filter_on_same_column(db: Database) -> None:
    """Klien tidak bisa menimpa filter server (mis. tenant/pemilik) pada kolom yang sama."""
    async with db.session() as s:
        await members.create(s, MemberIn(email="a@x", password_hash="h1"))
        await members.create(s, MemberIn(email="b@x", password_hash="h2"))
    async with db.session(commit=False) as s:
        server = {"email": "a@x"}
        assert await members.count(s, filters=server, client_filters={"email": "b@x"}) == 0
        assert await members.count(s, filters=server, client_filters={"email__contains": "a"}) == 1
        got = await members.find(s, filters=server, client_filters={"email__isnull": "false"})
        assert [m.email for m in got] == ["a@x"]


async def test_client_filters_coerce_query_string_values(db: Database) -> None:
    async with db.session() as s:
        for name, age in (("Ann", 30), ("Bob", 25), ("Cy", 41)):
            await heroes.create(s, HeroIn(name=name, age=age))
    async with db.session(commit=False) as s:
        page = await heroes.paginate(s, client_filters={"age__gte": "30"}, client_sort="-age")
        assert [h.name for h in page.items] == ["Cy", "Ann"]
        assert await heroes.count(s, client_filters={"name__in": "Ann,Bob"}) == 2
        with pytest.raises(InvalidQueryError):
            await heroes.find(s, client_filters={"age__gte": "abc"})
        with pytest.raises(InvalidQueryError):
            await heroes.find(s, client_filters={"age__zzz": 1})


async def test_empty_client_sort_falls_back_to_default_sort(db: Database) -> None:
    """Regresi: '?sort=' kosong dari query-string tidak boleh mematikan default_sort."""
    ordered = CRUDRepository[Hero, HeroIn, HeroPatch](Hero, default_sort="-age")
    async with db.session() as s:
        for name, age in (("a", 10), ("b", 30), ("c", 20)):
            await heroes.create(s, HeroIn(name=name, age=age))
    async with db.session(commit=False) as s:
        for empty in ("", " , ", None):
            assert [h.age for h in await ordered.find(s, client_sort=empty)] == [30, 20, 10]
