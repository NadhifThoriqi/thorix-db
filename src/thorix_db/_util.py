from __future__ import annotations

from datetime import UTC, datetime
from typing import Any, cast

from sqlalchemy import DateTime, Table, TypeDecorator
from sqlalchemy.engine import Dialect
from sqlmodel import SQLModel


def utcnow() -> datetime:
    """Waktu UTC *timezone-aware*."""
    return datetime.now(UTC)


class UTCDateTime(TypeDecorator[datetime]):
    """Simpan sebagai UTC, kembalikan selalu *aware* UTC — identik di SQLite, MySQL, PostgreSQL.

    Nilai naive yang masuk dianggap UTC (bukan error), sehingga aman untuk data impor.
    """

    impl = DateTime(timezone=True)
    cache_ok = True

    def process_bind_param(self, value: datetime | None, dialect: Dialect) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        value = value.astimezone(UTC)
        # MySQL/SQLite tidak punya tipe timezone: simpan sebagai UTC naive.
        return value if dialect.name == "postgresql" else value.replace(tzinfo=None)

    def process_result_value(self, value: datetime | None, dialect: Dialect) -> datetime | None:
        if value is None:
            return None
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)

    def coerce_compared_value(self, op: Any, value: Any) -> Any:
        return self


def table_of(model: type[SQLModel]) -> Table:
    """``Model.__table__`` dengan tipe yang jelas untuk Pylance/pyright strict."""
    return cast(Table, getattr(model, "__table__"))  # noqa: B009 - akses atribut dinamis agar lolos pyright strict
