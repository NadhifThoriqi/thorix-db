"""Exception terstruktur + penerjemah error database mentah (SQLite/MySQL/PostgreSQL)."""

from __future__ import annotations

import re
from typing import Any

from sqlalchemy.exc import DBAPIError, IntegrityError

__all__ = [
    "DuplicateError",
    "ImportDataError",
    "IntegrityViolationError",
    "InvalidQueryError",
    "InvalidReferenceError",
    "NotFoundError",
    "NullViolationError",
    "ReferencedError",
    "RepositoryError",
    "translate_db_error",
]


class RepositoryError(Exception):
    """Basis semua error terstruktur. ``status_code`` siap dipakai untuk respons HTTP."""

    status_code: int = 400
    code: str = "repository_error"
    default_message: str = "Terjadi kesalahan pada database."

    def __init__(
        self,
        message: str | None = None,
        *,
        detail: dict[str, Any] | None = None,
        raw: str | None = None,
    ) -> None:
        self.message: str = message or self.default_message
        self.detail: dict[str, Any] = detail or {}
        self.raw: str | None = raw  # pesan asli dari driver (untuk log, jangan kirim ke klien)
        super().__init__(self.message)

    def to_dict(self) -> dict[str, Any]:
        return {"error": self.code, "message": self.message, "detail": self.detail}


class NotFoundError(RepositoryError):
    status_code = 404
    code = "not_found"
    default_message = "Data tidak ditemukan."


class DuplicateError(RepositoryError):
    status_code = 409
    code = "duplicate_entry"
    default_message = "Data duplikat: nilai tersebut sudah ada."


class ReferencedError(RepositoryError):
    status_code = 409
    code = "still_referenced"
    default_message = "Data tidak bisa dihapus/diubah karena masih dipakai data lain."


class InvalidReferenceError(RepositoryError):
    status_code = 400
    code = "invalid_reference"
    default_message = "Referensi tidak valid: data induk yang dituju tidak ada."


class NullViolationError(RepositoryError):
    status_code = 400
    code = "null_violation"
    default_message = "Ada kolom wajib yang kosong."


class IntegrityViolationError(RepositoryError):
    status_code = 409
    code = "integrity_error"
    default_message = "Data melanggar aturan integritas database."


class InvalidQueryError(RepositoryError):
    status_code = 400
    code = "invalid_query"
    default_message = "Parameter query tidak valid."


class ImportDataError(RepositoryError):
    status_code = 400
    code = "invalid_import_data"
    default_message = "Data import tidak valid."


_SQLITE_COLS = re.compile(r"(?:UNIQUE|NOT NULL) constraint failed: (.+)$", re.IGNORECASE)
_PG_KEY = re.compile(r"Key \((?P<cols>[^)]+)\)=", re.IGNORECASE)
_PG_NULL = re.compile(r'null value in column "(?P<col>[^"]+)"', re.IGNORECASE)
_MYSQL_KEY = re.compile(r"for key '(?P<key>[^']+)'", re.IGNORECASE)
_MYSQL_COL = re.compile(r"(?:Column|Field) '(?P<col>[^']+)'", re.IGNORECASE)


def _codes(orig: BaseException | None) -> tuple[int | None, str | None]:
    """Ambil kode error MySQL (int) dan SQLSTATE PostgreSQL (str) bila ada."""
    if orig is None:
        return None, None
    args: tuple[Any, ...] = getattr(orig, "args", ())
    mysql = args[0] if args and isinstance(args[0], int) else None
    cause = getattr(orig, "__cause__", None)
    sqlstate = (
        getattr(orig, "sqlstate", None)
        or getattr(cause, "sqlstate", None)
        or getattr(orig, "pgcode", None)
    )
    return mysql, sqlstate if isinstance(sqlstate, str) else None


def _fields(raw: str) -> list[str]:
    if m := _SQLITE_COLS.search(raw):
        return [c.strip().split(".")[-1] for c in m.group(1).split(",")]
    if m := _PG_KEY.search(raw):
        return [c.strip().strip('"') for c in m.group("cols").split(",")]
    if m := _PG_NULL.search(raw):
        return [m.group("col")]
    if m := _MYSQL_KEY.search(raw):
        return [m.group("key").split(".")[-1]]
    if m := _MYSQL_COL.search(raw):
        return [m.group("col")]
    return []


def translate_db_error(exc: DBAPIError, *, operation: str | None = None) -> RepositoryError | None:
    """Ubah ``IntegrityError`` mentah menjadi exception terstruktur.

    ``operation`` ("create" | "update" | "delete" | "import") membantu membedakan arah
    pelanggaran foreign key di SQLite, yang pesannya tidak menyebut arah.
    Mengembalikan ``None`` untuk error non-integritas (biarkan error aslinya naik).
    """
    if not isinstance(exc, IntegrityError):
        return None
    orig = exc.orig
    raw = str(orig) if orig is not None else str(exc)
    # asyncpg memisahkan "DETAIL: Key (kolom)=(nilai) ..." ke atribut tersendiri
    cause = getattr(orig, "__cause__", None)
    for attr in ("detail", "column_name"):
        extra = getattr(cause, attr, None)
        if isinstance(extra, str) and extra:
            raw += f"\n{attr}: {extra}" if attr == "detail" else f'\nnull value in column "{extra}"'
    low = raw.lower()
    mysql, sqlstate = _codes(orig)
    fields = _fields(raw)
    detail: dict[str, Any] = {"fields": fields} if fields else {}

    if (
        sqlstate == "23505"
        or mysql == 1062
        or "unique constraint" in low
        or "duplicate entry" in low
        or "duplicate key" in low
    ):
        return DuplicateError(detail=detail, raw=raw)

    if sqlstate == "23503" or mysql in (1451, 1452) or "foreign key" in low:
        referenced = (
            mysql == 1451
            or "still referenced" in low
            or "cannot delete or update a parent row" in low
            or "update or delete on table" in low
            or (sqlstate is None and mysql is None and operation == "delete")
        )
        return (
            ReferencedError(detail=detail, raw=raw)
            if referenced
            else InvalidReferenceError(detail=detail, raw=raw)
        )

    if (
        sqlstate == "23502"
        or mysql in (1048, 1364)
        or "not null constraint" in low
        or "cannot be null" in low
        or "doesn't have a default value" in low
    ):
        return NullViolationError(detail=detail, raw=raw)

    return IntegrityViolationError(detail=detail, raw=raw)
