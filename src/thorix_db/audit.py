"""thorix_db.audit — TimestampMixin, SoftDeleteMixin, dan audit log otomatis dalam transaksi yang sama.

Pemakaian::

    class Hero(TimestampMixin, SoftDeleteMixin, AuditedMixin, table=True):
        id: int | None = Field(default=None, primary_key=True)
        name: str

    with actor_context(current_user.id):      # atau set_actor(...) di dependency FastAPI
        await repo.update(session, 1, data)   # baris audit_log ikut tersimpan di transaksi yang sama

Mengimpor modul ini mendaftarkan tabel ``audit_log`` ke ``SQLModel.metadata`` dan memasang
listener sesi (idempotent). Hanya model ber-``AuditedMixin`` yang dicatat.
"""

from __future__ import annotations

from collections.abc import Generator, Sequence
from contextlib import contextmanager
from contextvars import ContextVar, Token
from dataclasses import dataclass
from datetime import date, datetime, time
from decimal import Decimal
from enum import Enum
from typing import Any, ClassVar, TypeVar, cast
from uuid import UUID

from sqlalchemy import JSON, Column, ColumnElement, event, insert
from sqlalchemy import inspect as sa_inspect
from sqlalchemy.orm import Session as SASession
from sqlmodel import Field, SQLModel, col, select
from sqlmodel.ext.asyncio.session import AsyncSession
from sqlmodel.sql.expression import SelectOfScalar

from thorix_db._util import UTCDateTime, table_of, utcnow

__all__ = [
    "AuditLog",
    "AuditedMixin",
    "SoftDeleteMixin",
    "TimestampMixin",
    "UTCDateTime",
    "active",
    "actor_context",
    "current_actor",
    "history",
    "install_audit",
    "select_active",
    "set_actor",
    "uninstall_audit",
]


# ----------------------------------------------------------------------------- mixins
class TimestampMixin(SQLModel):
    created_at: datetime = Field(default_factory=utcnow, sa_type=UTCDateTime, nullable=False)
    updated_at: datetime = Field(
        default_factory=utcnow,
        sa_type=UTCDateTime,
        nullable=False,
        sa_column_kwargs={"onupdate": utcnow},
    )


class SoftDeleteMixin(SQLModel):
    is_deleted: bool = Field(default=False, index=True, nullable=False)
    deleted_at: datetime | None = Field(default=None, sa_type=UTCDateTime, index=True)

    def soft_delete(self) -> None:
        self.is_deleted = True
        self.deleted_at = utcnow()

    def restore(self) -> None:
        self.is_deleted = False
        self.deleted_at = None


class AuditedMixin(SQLModel):
    """Penanda: perubahan model ini dicatat ke ``audit_log``.

    Kolom yang diabaikan bisa diatur lewat ``__audit_exclude__`` pada model.
    """

    __audit_exclude__: ClassVar[frozenset[str]] = frozenset({"updated_at"})


SoftT = TypeVar("SoftT", bound=SoftDeleteMixin)


def active(model: type[SoftDeleteMixin]) -> ColumnElement[bool]:
    """Kondisi WHERE: hanya data yang belum di-soft delete."""
    return col(model.is_deleted).is_(False)


def select_active(model: type[SoftT]) -> SelectOfScalar[SoftT]:
    """``select(Model)`` yang otomatis menyembunyikan data soft-deleted."""
    return select(model).where(active(model))


# --------------------------------------------------------------------------- audit log
class AuditLog(SQLModel, table=True):
    __tablename__ = "audit_log"  # pyright: ignore[reportAssignmentType]

    id: int | None = Field(default=None, primary_key=True)
    created_at: datetime = Field(default_factory=utcnow, sa_type=UTCDateTime, index=True)
    actor_id: str | None = Field(default=None, index=True, max_length=100)
    action: str = Field(index=True, max_length=20)  # create|update|delete|soft_delete|restore
    table_name: str = Field(index=True, max_length=128)
    record_id: str = Field(index=True, max_length=128)
    # create: new_data = snapshot; delete: old_data = snapshot; update: hanya kolom yang berubah
    old_data: dict[str, Any] | None = Field(default=None, sa_column=Column(JSON, nullable=True))
    new_data: dict[str, Any] | None = Field(default=None, sa_column=Column(JSON, nullable=True))


_actor: ContextVar[str | None] = ContextVar("thorix_audit_actor", default=None)


def set_actor(actor_id: str | int | None) -> Token[str | None]:
    return _actor.set(None if actor_id is None else str(actor_id))


def current_actor() -> str | None:
    return _actor.get()


@contextmanager
def actor_context(actor_id: str | int | None) -> Generator[None, None, None]:
    token = set_actor(actor_id)
    try:
        yield
    finally:
        _actor.reset(token)


async def history(
    session: AsyncSession, table_name: str, record_id: str | int
) -> Sequence[AuditLog]:
    stmt = (
        select(AuditLog)
        .where(AuditLog.table_name == table_name, AuditLog.record_id == str(record_id))
        .order_by(col(AuditLog.id))
    )
    return (await session.exec(stmt)).all()


# -------------------------------------------------------------------- event listeners
_PENDING_KEY = "thorix_audit_pending"
_state = {"installed": False}


@dataclass
class _Pending:
    action: str
    obj: AuditedMixin
    table: str
    record_id: str | None
    old: dict[str, Any] | None
    new: dict[str, Any] | None


def _jsonable(v: Any) -> Any:
    if v is None or isinstance(v, (str, int, float, bool)):
        return v
    if isinstance(v, (datetime, date, time)):
        return v.isoformat()
    if isinstance(v, (Decimal, UUID)):
        return str(v)
    if isinstance(v, Enum):
        return _jsonable(v.value)
    if isinstance(v, (bytes, bytearray)):
        return bytes(v).hex()
    if isinstance(v, dict):
        return {str(k): _jsonable(x) for k, x in cast(dict[Any, Any], v).items()}
    if isinstance(v, (list, tuple, set)):
        return [_jsonable(x) for x in cast(list[Any], v)]
    return str(v)


_SENSITIVE_AUDIT_MARKERS = (
    "password",
    "passwd",
    "secret",
    "token",
    "hash",
    "salt",
    "api_key",
    "apikey",
)


def _is_excluded(obj: AuditedMixin, key: str) -> bool:
    if key in type(obj).__audit_exclude__:
        return True
    low = key.lower()
    return any(m in low for m in _SENSITIVE_AUDIT_MARKERS)


def _table_name(obj: AuditedMixin) -> str:
    return table_of(type(obj)).name


def _record_id(obj: AuditedMixin) -> str:
    # identity key baru ada setelah flush selesai; PK dari atribut instance sudah terisi sejak INSERT
    pk = sa_inspect(obj).mapper.primary_key_from_instance(obj)
    return ",".join(str(i) for i in pk if i is not None)


def _snapshot(obj: AuditedMixin) -> dict[str, Any]:
    state = sa_inspect(obj)
    return {
        a.key: _jsonable(getattr(obj, a.key))
        for a in state.mapper.column_attrs
        if not _is_excluded(obj, a.key)
    }


def _changes(obj: AuditedMixin) -> tuple[dict[str, Any], dict[str, Any]]:
    state = sa_inspect(obj)
    old: dict[str, Any] = {}
    new: dict[str, Any] = {}
    for attr in state.mapper.column_attrs:
        if _is_excluded(obj, attr.key):
            continue
        hist = state.attrs[attr.key].history
        if hist.has_changes():
            old[attr.key] = _jsonable(hist.deleted[0]) if hist.deleted else None
            new[attr.key] = _jsonable(hist.added[0]) if hist.added else None
    return old, new


def _classify(new: dict[str, Any]) -> str:
    if new.get("is_deleted") is True or ("deleted_at" in new and new["deleted_at"] is not None):
        return "soft_delete"
    if new.get("is_deleted") is False or ("deleted_at" in new and new["deleted_at"] is None):
        return "restore"
    return "update"


def _before_flush(session: SASession, _ctx: Any, _instances: Any) -> None:
    pending: list[_Pending] = []
    session.info[_PENDING_KEY] = pending  # selalu reset: sisa flush gagal tidak ikut tercatat
    for obj in list(session.new):
        if isinstance(obj, AuditedMixin):
            pending.append(_Pending("create", obj, _table_name(obj), None, None, None))
    for obj in list(session.dirty):
        if isinstance(obj, AuditedMixin) and session.is_modified(obj):
            old, new = _changes(obj)
            if old or new:
                pending.append(
                    _Pending(_classify(new), obj, _table_name(obj), _record_id(obj), old, new)
                )
    for obj in list(session.deleted):
        if isinstance(obj, AuditedMixin):
            pending.append(
                _Pending("delete", obj, _table_name(obj), _record_id(obj), _snapshot(obj), None)
            )


def _after_flush(session: SASession, _ctx: Any) -> None:
    pending = cast("list[_Pending] | None", session.info.pop(_PENDING_KEY, None))
    if not pending:
        return
    actor = current_actor() or cast("str | None", session.info.get("actor_id"))
    rows: list[dict[str, Any]] = []
    for p in pending:
        if p.action == "create":  # PK baru diketahui setelah flush
            p.record_id = _record_id(p.obj)
            p.new = _snapshot(p.obj)
        rows.append(
            {
                "created_at": utcnow(),
                "actor_id": actor,
                "action": p.action,
                "table_name": p.table,
                "record_id": p.record_id or "",
                "old_data": p.old,
                "new_data": p.new,
            }
        )
    session.connection().execute(insert(table_of(AuditLog)), rows)


def install_audit() -> None:
    if _state["installed"]:
        return
    event.listen(SASession, "before_flush", _before_flush)
    event.listen(SASession, "after_flush", _after_flush)
    _state["installed"] = True


def uninstall_audit() -> None:
    if not _state["installed"]:
        return
    event.remove(SASession, "before_flush", _before_flush)
    event.remove(SASession, "after_flush", _after_flush)
    _state["installed"] = False


install_audit()
