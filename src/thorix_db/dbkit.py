"""thorix_db.dbkit — AsyncEngine, session factory, dan FastAPI lifespan untuk SQLite/MySQL/PostgreSQL."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from typing import Any

from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy import MetaData, event, text
from sqlalchemy.engine import URL, make_url
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool
from sqlmodel import SQLModel
from sqlmodel.ext.asyncio.session import AsyncSession

__all__ = [
    "Database",
    "DatabaseConnectionError",
    "DatabaseSettings",
    "UnsupportedDialectError",
    "normalize_url",
]

_DEFAULT_DRIVERS = {"sqlite": "aiosqlite", "postgresql": "asyncpg", "mysql": "aiomysql"}
_ALIASES = {"postgres": "postgresql", "mariadb": "mysql", "sqlite3": "sqlite"}
_ASYNC_DRIVERS = {"aiosqlite", "asyncpg", "aiomysql", "asyncmy", "psycopg"}


class UnsupportedDialectError(ValueError):
    """Dialek database tidak dikenali."""


class DatabaseConnectionError(RuntimeError):
    """Gagal terhubung ke database (pesan sudah dirapikan, password disembunyikan)."""


def normalize_url(url: str | URL) -> URL:
    """Pilih driver async otomatis: ``postgres://`` → ``postgresql+asyncpg://``, dst."""
    parsed = make_url(url)
    backend, _, driver = parsed.drivername.partition("+")
    backend = _ALIASES.get(backend, backend)
    if backend not in _DEFAULT_DRIVERS:
        raise UnsupportedDialectError(
            f"Dialek '{backend}' tidak didukung. Gunakan: {', '.join(sorted(_DEFAULT_DRIVERS))}."
        )
    if driver not in _ASYNC_DRIVERS:  # kosong, atau driver sync seperti psycopg2/pymysql
        driver = _DEFAULT_DRIVERS[backend]
    return parsed.set(drivername=f"{backend}+{driver}")


class DatabaseSettings(BaseSettings):
    """Konfigurasi database. Bisa dari argumen, environment (prefix ``DB_``), atau ``.env``.

    Dua cara mengisi koneksi: ``DB_URL=postgresql://user:pw@host/db`` **atau** komponen
    terpisah (``DB_DIALECT``, ``DB_HOST``, ``DB_PORT``, ``DB_USER``, ``DB_PASSWORD``, ``DB_NAME``).
    """

    model_config = SettingsConfigDict(
        env_prefix="DB_", env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    url: str | None = None
    dialect: str = "sqlite"
    host: str = "localhost"
    port: int | None = None
    user: str | None = None
    password: str | None = None
    name: str = "app.db"

    echo: bool = False
    pool_size: int = 5
    max_overflow: int = 10
    pool_timeout: float = 30
    pool_recycle: int = 1800
    pool_pre_ping: bool = True
    connect_timeout: float = 10
    connect_retries: int = 0  # berguna di docker-compose: tunggu DB siap saat startup
    connect_retry_delay: float = 1.0

    sqlite_foreign_keys: bool = True  # PRAGMA foreign_keys=ON (default SQLite: mati!)
    sqlite_wal: bool = True  # PRAGMA journal_mode=WAL untuk file database

    def build_url(self) -> URL:
        if self.url:
            return normalize_url(self.url)
        dialect = self.dialect.lower()
        backend = _ALIASES.get(dialect, dialect)
        if backend == "sqlite":
            return normalize_url(URL.create("sqlite", database=self.name))
        return normalize_url(
            URL.create(
                backend,
                username=self.user,
                password=self.password,
                host=self.host,
                port=self.port,
                database=self.name,
            )
        )


def _is_memory_sqlite(url: URL) -> bool:
    return url.get_backend_name() == "sqlite" and url.database in (None, "", ":memory:")


def _create_engine(url: URL, s: DatabaseSettings) -> AsyncEngine:
    backend = url.get_backend_name()
    kwargs: dict[str, Any] = {"echo": s.echo, "pool_pre_ping": s.pool_pre_ping}
    if backend == "sqlite":
        if _is_memory_sqlite(url):
            kwargs["poolclass"] = StaticPool  # satu koneksi dibagi, agar :memory: tidak hilang
            kwargs["connect_args"] = {"check_same_thread": False}
        else:
            kwargs["connect_args"] = {"timeout": s.connect_timeout}
    else:
        kwargs.update(
            pool_size=s.pool_size,
            max_overflow=s.max_overflow,
            pool_timeout=s.pool_timeout,
            pool_recycle=s.pool_recycle,
        )
        kwargs["connect_args"] = (
            {"timeout": s.connect_timeout}
            if backend == "postgresql"
            else {"connect_timeout": s.connect_timeout}
        )

    engine = create_async_engine(url, **kwargs)

    if backend == "sqlite":
        wal = s.sqlite_wal and not _is_memory_sqlite(url)

        @event.listens_for(engine.sync_engine, "connect")
        def _sqlite_connect(dbapi_conn: Any, _record: Any) -> None:  # pyright: ignore[reportUnusedFunction]
            # Driver sqlite3 tidak mengirim BEGIN sebelum SAVEPOINT, sehingga RELEASE pada
            # SAVEPOINT terluar langsung meng-commit dan merusak atomisitas rollback.
            # Resep resmi SQLAlchemy: matikan manajemen transaksi driver, kirim BEGIN sendiri.
            dbapi_conn.isolation_level = None
            cur = dbapi_conn.cursor()
            if s.sqlite_foreign_keys:
                cur.execute("PRAGMA foreign_keys=ON")
            if wal:
                cur.execute("PRAGMA journal_mode=WAL")
            cur.close()

        @event.listens_for(engine.sync_engine, "begin")
        def _sqlite_begin(conn: Any) -> None:  # pyright: ignore[reportUnusedFunction]
            conn.exec_driver_sql("BEGIN")

    return engine


def _friendly_message(url: URL, exc: BaseException) -> str:
    raw = str(getattr(exc, "orig", None) or exc).strip()
    reason = raw.splitlines()[0] if raw else type(exc).__name__
    if len(reason) > 200:
        reason = reason[:197] + "..."
    target = url.render_as_string(hide_password=True)
    if url.get_backend_name() == "sqlite":
        hint = "Periksa path file dan izin tulis pada foldernya."
    else:
        hint = "Pastikan server database menyala, host/port benar, dan kredensial valid."
    return f"Tidak dapat terhubung ke database ({target}). {hint} Penyebab: {reason}"


class Database:
    """Satu objek untuk engine + session factory + dependency FastAPI.

    >>> db = Database.from_url("postgresql://user:pw@localhost/app")
    >>> app = FastAPI(lifespan=db.lifespan(create_tables=True))
    >>> SessionDep = Annotated[AsyncSession, Depends(db.session_dep)]
    """

    def __init__(self, settings: DatabaseSettings | None = None) -> None:
        self.settings: DatabaseSettings = settings or DatabaseSettings()
        self.url: URL = self.settings.build_url()
        self.engine: AsyncEngine = _create_engine(self.url, self.settings)
        self.session_factory: async_sessionmaker[AsyncSession] = async_sessionmaker(
            self.engine, class_=AsyncSession, expire_on_commit=False
        )

    @classmethod
    def from_url(cls, url: str, **settings: Any) -> Database:
        return cls(DatabaseSettings(url=url, **settings))

    def __repr__(self) -> str:
        return f"Database({self.url.render_as_string(hide_password=True)!r})"

    @property
    def dialect(self) -> str:
        return self.url.get_backend_name()

    # ------------------------------------------------------------------ sessions
    @asynccontextmanager
    async def session(self, *, commit: bool = True) -> AsyncGenerator[AsyncSession, None]:
        """Session dengan auto-commit saat sukses dan auto-rollback saat exception."""
        async with self.session_factory() as session:
            try:
                yield session
                if commit:
                    await session.commit()
            except BaseException:
                await session.rollback()
                raise

    async def session_dep(self) -> AsyncGenerator[AsyncSession, None]:
        """Dependency FastAPI: ``Depends(db.session_dep)``."""
        async with self.session() as session:
            yield session

    # ----------------------------------------------------------------- lifecycle
    async def check(self) -> None:
        """Cek koneksi (dengan retry sesuai ``connect_retries``)."""
        attempts = self.settings.connect_retries + 1
        last: Exception | None = None
        for attempt in range(attempts):
            try:
                async with self.engine.connect() as conn:
                    await conn.execute(text("SELECT 1"))
                return
            except Exception as exc:  # noqa: BLE001 - tiap driver melempar tipe error berbeda
                last = exc
                if attempt < attempts - 1:
                    await asyncio.sleep(self.settings.connect_retry_delay)
        assert last is not None
        raise DatabaseConnectionError(_friendly_message(self.url, last)) from last

    async def create_all(self, metadata: MetaData | None = None) -> None:
        async with self.engine.begin() as conn:
            await conn.run_sync((metadata or SQLModel.metadata).create_all)

    async def dispose(self) -> None:
        await self.engine.dispose()

    def lifespan(
        self, *, create_tables: bool = False
    ) -> Callable[[Any], AbstractAsyncContextManager[None]]:
        """Lifespan FastAPI: health check saat start, dispose engine saat stop."""

        @asynccontextmanager
        async def _lifespan(_app: Any) -> AsyncGenerator[None, None]:
            await self.check()
            if create_tables:
                await self.create_all()
            try:
                yield
            finally:
                await self.dispose()

        return _lifespan
