"""thorix_db.crud — repository CRUD async generik (strict-typed) untuk SQLModel."""

from __future__ import annotations

import math
from collections.abc import AsyncGenerator, Mapping, Sequence
from contextlib import asynccontextmanager
from typing import Any, Generic, TypeVar

from pydantic import BaseModel, TypeAdapter, ValidationError
from sqlalchemy import ColumnElement, func
from sqlalchemy import inspect as sa_inspect
from sqlalchemy.exc import IntegrityError, NoInspectionAvailable
from sqlmodel import SQLModel, col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from thorix_db._util import utcnow
from thorix_db.errors import InvalidQueryError, NotFoundError, translate_db_error

__all__ = ["CRUDRepository", "Page"]

T = TypeVar("T")
ModelT = TypeVar("ModelT", bound=SQLModel)
CreateT = TypeVar("CreateT", bound=BaseModel)
UpdateT = TypeVar("UpdateT", bound=BaseModel)

# Nama kolom yang otomatis TIDAK boleh difilter/di-sort oleh klien (kecuali di-whitelist eksplisit).
_SENSITIVE_MARKERS = ("password", "passwd", "secret", "token", "hash", "salt", "api_key", "apikey")

_OPS = frozenset(
    {"eq", "ne", "gt", "gte", "lt", "lte", "in", "nin", "like", "ilike",
     "contains", "startswith", "endswith", "isnull"}
)  # fmt: skip


class Page(BaseModel, Generic[T]):
    """Format pagination standar. Pakai ``Page[HeroRead]`` sebagai ``response_model``."""

    items: list[T]
    total: int
    page: int
    size: int
    pages: int
    has_next: bool
    has_prev: bool


def _escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


class CRUDRepository(Generic[ModelT, CreateT, UpdateT]):
    """CRUD generik. Repository hanya *flush*; commit dilakukan oleh ``Database.session()``/``session_dep``.

    Setiap operasi tulis berjalan di dalam SAVEPOINT: bila gagal (mis. ``DuplicateError``), hanya
    operasi itu yang dibatalkan. Pekerjaan lain di session yang sama tetap utuh, sehingga aman
    bila pemanggil menangkap error lalu melanjutkan.

    Filter memakai ``field`` atau ``field__op`` dengan op: eq, ne, gt, gte, lt, lte, in, nin,
    like, ilike, contains, startswith, endswith, isnull. Sort: ``"-created_at,name"``.
    Jika model punya ``is_deleted``/``deleted_at``, delete otomatis berupa soft delete.

    **Dua jalur masukan: tepercaya vs klien.** Filter seperti ``password_hash__startswith`` bisa dipakai
    klien untuk menebak isi kolom sedikit demi sedikit, tetapi kode server sendiri sah memfilter kolom
    apa pun (mis. mencari user berdasarkan ``token``). Karena itu ada dua jalur:

    * ``filters`` / ``sort`` — dari **kode server yang tepercaya**. Boleh kolom apa saja. Kolom/operator
      yang salah ketik adalah bug pemrograman → ``ValueError`` (HTTP 500), bukan 400.
    * ``client_filters`` / ``client_sort`` — dari **input tak tepercaya** (query-string, body request).
      Dibatasi oleh ``filterable_fields`` / ``sortable_fields``; bila tidak diisi, semua kolom boleh
      **kecuali** yang namanya mengandung ``password``, ``passwd``, ``secret``, ``token``, ``hash``,
      ``salt``, ``api_key``. Pelanggaran → ``InvalidQueryError`` (400); kolom terlarang dan kolom yang
      tidak ada memberi pesan sama (skema tidak bocor).

    Jangan pernah meneruskan data request ke ``filters=``/``sort=``: jalur itu tidak dibatasi apa pun.
    Keduanya bisa dipakai bersamaan (digabung dengan AND); ``client_sort`` yang terisi menggantikan
    ``sort``/``default_sort``.
    """

    def __init__(
        self,
        model: type[ModelT],
        *,
        search_fields: Sequence[str] = (),
        filterable_fields: Sequence[str] | None = None,
        sortable_fields: Sequence[str] | None = None,
        default_sort: str | None = None,
        max_page_size: int = 200,
    ) -> None:
        try:
            mapper = sa_inspect(model)
        except NoInspectionAvailable as exc:
            raise TypeError(f"{model.__name__} harus model SQLModel dengan table=True.") from exc
        pks = mapper.primary_key  # pyright: ignore[reportUnknownMemberType]
        if len(pks) != 1:
            raise TypeError("CRUDRepository hanya mendukung primary key tunggal.")
        self.model: type[ModelT] = model
        self.pk_name: str = mapper.get_property_by_column(pks[0]).key  # pyright: ignore[reportUnknownMemberType]
        self.fields: frozenset[str] = frozenset(model.model_fields)
        self.soft_delete: bool = bool({"is_deleted", "deleted_at"} & self.fields)
        self.default_sort = default_sort
        self.max_page_size = max_page_size
        for name in search_fields:
            self._check_field(name)
        self.search_fields: tuple[str, ...] = tuple(search_fields)
        default_allowed = frozenset(
            f for f in self.fields if not any(m in f.lower() for m in _SENSITIVE_MARKERS)
        )
        for whitelist in (filterable_fields, sortable_fields):
            for name in whitelist or ():
                self._check_field(name)
        self.filterable_fields: frozenset[str] = (
            frozenset(filterable_fields) if filterable_fields is not None else default_allowed
        )
        self.sortable_fields: frozenset[str] = (
            frozenset(sortable_fields) if sortable_fields is not None else default_allowed
        )
        self._adapters: dict[str, TypeAdapter[Any]] = {}

    # ----------------------------------------------------------------- helpers
    def _check_field(self, name: str) -> None:
        """Jalur tepercaya: kolom tak ada = bug pemrograman, bukan kesalahan klien."""
        if name not in self.fields:
            raise ValueError(f"Kolom '{name}' tidak ada pada {self.model.__name__}.")

    def _client_attr(self, name: str, allowed: frozenset[str], purpose: str) -> Any:
        """Kolom yang datang dari klien: harus ada DAN diizinkan. Pesan sama untuk kedua kasus."""
        if name not in self.fields or name not in allowed:
            raise InvalidQueryError(
                f"Kolom '{name}' tidak tersedia untuk {purpose}.", detail={"field": name}
            )
        return self._attr(name)

    def _attr(self, name: str) -> Any:
        self._check_field(name)
        return col(getattr(self.model, name))

    def _coerce(self, name: str, value: Any) -> Any:
        adapter = self._adapters.get(name)
        if adapter is None:
            annotation = self.model.model_fields[name].annotation
            adapter = TypeAdapter[Any](annotation if annotation is not None else Any)
            self._adapters[name] = adapter
        try:
            return adapter.validate_python(value)
        except ValidationError as exc:
            raise InvalidQueryError(
                f"Nilai filter untuk '{name}' tidak valid.", detail={"field": name}
            ) from exc

    def _soft_conditions(self, include_deleted: bool) -> list[ColumnElement[bool]]:
        if not self.soft_delete or include_deleted:
            return []
        if "is_deleted" in self.fields:
            return [self._attr("is_deleted").is_(False)]
        return [self._attr("deleted_at").is_(None)]

    def _filter_conditions(
        self, filters: Mapping[str, Any] | None, *, client: bool
    ) -> list[ColumnElement[bool]]:
        conds: list[ColumnElement[bool]] = []
        for key, value in (filters or {}).items():
            name, _, op = key.partition("__")
            op = op or "eq"
            if op not in _OPS:
                if not client:
                    raise ValueError(f"Operator filter '{op}' tidak dikenal.")
                raise InvalidQueryError(f"Operator filter '{op}' tidak dikenal.", detail={"op": op})
            c = (
                self._client_attr(name, self.filterable_fields, "filter")
                if client
                else self._attr(name)
            )
            if op in ("eq", "ne"):
                v = None if value is None else self._coerce(name, value)
                if op == "eq":
                    conds.append(c.is_(None) if v is None else c == v)
                else:
                    conds.append(c.is_not(None) if v is None else c != v)
            elif op in ("gt", "gte", "lt", "lte"):
                v = self._coerce(name, value)
                conds.append({"gt": c > v, "gte": c >= v, "lt": c < v, "lte": c <= v}[op])
            elif op in ("in", "nin"):
                raw = value.split(",") if isinstance(value, str) else list(value)
                items = [self._coerce(name, x) for x in raw]
                conds.append(c.in_(items) if op == "in" else c.not_in(items))
            elif op == "isnull":
                try:
                    flag = TypeAdapter(bool).validate_python(value)
                except ValidationError as exc:
                    raise InvalidQueryError(
                        f"Nilai filter isnull untuk '{name}' harus boolean.",
                        detail={"field": name},
                    ) from exc
                conds.append(c.is_(None) if flag else c.is_not(None))
            elif op == "like":
                conds.append(c.like(str(value)))
            elif op == "ilike":
                conds.append(c.ilike(str(value)))
            else:
                esc = _escape_like(str(value))
                pattern = {"contains": f"%{esc}%", "startswith": f"{esc}%", "endswith": f"%{esc}"}[op]
                conds.append(c.ilike(pattern, escape="\\"))
        return conds

    def _search_condition(self, search: str | None) -> list[ColumnElement[bool]]:
        if not search or not self.search_fields:
            return []
        pattern = f"%{_escape_like(search.strip())}%"
        from sqlalchemy import or_

        return [or_(*(self._attr(f).ilike(pattern, escape="\\") for f in self.search_fields))]

    @staticmethod
    def _tokens(sort: str | Sequence[str] | None) -> list[str]:
        raw = sort.split(",") if isinstance(sort, str) else list(sort or [])
        return [t.strip() for t in raw if t.strip()]

    def _order_by(
        self, sort: str | Sequence[str] | None, client_sort: str | Sequence[str] | None
    ) -> list[Any]:
        client_tokens = self._tokens(client_sort)
        from_client = bool(client_tokens)
        tokens = client_tokens or self._tokens(sort if sort is not None else self.default_sort)
        orders: list[Any] = []
        used: set[str] = set()
        for token in tokens:
            desc = token.startswith("-")
            name = token.lstrip("+-").strip()
            c = (
                self._client_attr(name, self.sortable_fields, "sort")
                if from_client
                else self._attr(name)
            )
            used.add(name)
            orders.append(c.desc() if desc else c.asc())
        if self.pk_name not in used:  # tie-breaker agar pagination stabil
            orders.append(self._attr(self.pk_name).asc())
        return orders

    @asynccontextmanager
    async def _guard(self, session: AsyncSession, operation: str) -> AsyncGenerator[None, None]:
        """Jalankan perubahan + flush dalam SAVEPOINT; terjemahkan ``IntegrityError``.

        Perubahan pada objek harus dilakukan *di dalam* blok ``async with`` ini: ``begin_nested``
        mem-flush state yang tertunda sebelum SAVEPOINT dibuat, jadi mengubah objek lebih dulu
        akan membuat kegagalannya terjadi di luar SAVEPOINT.
        """
        try:
            async with session.begin_nested():
                yield
                await session.flush()
        except IntegrityError as exc:
            translated = translate_db_error(exc, operation=operation)
            if translated is None:
                raise
            raise translated from exc

    # ------------------------------------------------------------------- reads
    async def get(
        self, session: AsyncSession, id: Any, *, include_deleted: bool = False
    ) -> ModelT | None:
        stmt = (
            select(self.model)
            .where(self._attr(self.pk_name) == id)
            .where(*self._soft_conditions(include_deleted))
        )
        return (await session.exec(stmt)).first()

    async def get_or_404(
        self, session: AsyncSession, id: Any, *, include_deleted: bool = False
    ) -> ModelT:
        obj = await self.get(session, id, include_deleted=include_deleted)
        if obj is None:
            raise NotFoundError(
                f"{self.model.__name__} dengan id {id!r} tidak ditemukan.",
                detail={"id": str(id)},
            )
        return obj

    def _where(
        self,
        *,
        filters: Mapping[str, Any] | None,
        client_filters: Mapping[str, Any] | None,
        search: str | None,
        include_deleted: bool,
    ) -> list[ColumnElement[bool]]:
        return [
            *self._soft_conditions(include_deleted),
            *self._filter_conditions(filters, client=False),
            *self._filter_conditions(client_filters, client=True),
            *self._search_condition(search),
        ]

    async def find(
        self,
        session: AsyncSession,
        *,
        filters: Mapping[str, Any] | None = None,
        client_filters: Mapping[str, Any] | None = None,
        search: str | None = None,
        sort: str | Sequence[str] | None = None,
        client_sort: str | Sequence[str] | None = None,
        limit: int | None = None,
        include_deleted: bool = False,
    ) -> Sequence[ModelT]:
        conds = self._where(
            filters=filters,
            client_filters=client_filters,
            search=search,
            include_deleted=include_deleted,
        )
        stmt = select(self.model).where(*conds).order_by(*self._order_by(sort, client_sort))
        if limit is not None:
            stmt = stmt.limit(limit)
        return (await session.exec(stmt)).all()

    async def count(
        self,
        session: AsyncSession,
        *,
        filters: Mapping[str, Any] | None = None,
        client_filters: Mapping[str, Any] | None = None,
        search: str | None = None,
        include_deleted: bool = False,
    ) -> int:
        conds = self._where(
            filters=filters,
            client_filters=client_filters,
            search=search,
            include_deleted=include_deleted,
        )
        stmt = select(func.count()).select_from(self.model).where(*conds)
        return int((await session.exec(stmt)).one())

    async def exists(self, session: AsyncSession, id: Any) -> bool:
        return await self.get(session, id) is not None

    async def paginate(
        self,
        session: AsyncSession,
        *,
        filters: Mapping[str, Any] | None = None,
        client_filters: Mapping[str, Any] | None = None,
        search: str | None = None,
        sort: str | Sequence[str] | None = None,
        client_sort: str | Sequence[str] | None = None,
        page: int = 1,
        size: int = 20,
        include_deleted: bool = False,
    ) -> Page[ModelT]:
        page = max(1, page)
        size = max(1, min(size, self.max_page_size))
        conds = self._where(
            filters=filters,
            client_filters=client_filters,
            search=search,
            include_deleted=include_deleted,
        )
        total = int(
            (await session.exec(select(func.count()).select_from(self.model).where(*conds))).one()
        )
        stmt = (
            select(self.model)
            .where(*conds)
            .order_by(*self._order_by(sort, client_sort))
            .offset((page - 1) * size)
            .limit(size)
        )
        items = list((await session.exec(stmt)).all())
        pages = math.ceil(total / size) if total else 0
        return Page(
            items=items,
            total=total,
            page=page,
            size=size,
            pages=pages,
            has_next=page < pages,
            has_prev=page > 1,
        )

    # ------------------------------------------------------------------ writes
    async def create(
        self, session: AsyncSession, data: CreateT, *, extra: Mapping[str, Any] | None = None
    ) -> ModelT:
        payload = data.model_dump()
        if extra:
            payload.update(extra)
        obj = self.model.model_validate(payload)
        async with self._guard(session, "create"):
            session.add(obj)
        await session.refresh(obj)
        return obj

    async def update(
        self,
        session: AsyncSession,
        id: Any,
        data: UpdateT,
        *,
        extra: Mapping[str, Any] | None = None,
    ) -> ModelT:
        obj = await self.get_or_404(session, id)
        return await self.update_obj(session, obj, data, extra=extra)

    async def update_obj(
        self,
        session: AsyncSession,
        obj: ModelT,
        data: UpdateT,
        *,
        extra: Mapping[str, Any] | None = None,
    ) -> ModelT:
        values = data.model_dump(exclude_unset=True)
        if extra:
            values.update(extra)
        values.pop(self.pk_name, None)
        async with self._guard(session, "update"):
            obj.sqlmodel_update(values)
            session.add(obj)
        await session.refresh(obj)
        return obj

    async def delete(self, session: AsyncSession, id: Any, *, hard: bool = False) -> None:
        """Soft delete bila model mendukung (kecuali ``hard=True``); selain itu hapus permanen."""
        obj = await self.get_or_404(session, id, include_deleted=hard)
        async with self._guard(session, "delete"):
            if self.soft_delete and not hard:
                if "is_deleted" in self.fields:
                    obj.is_deleted = True
                if "deleted_at" in self.fields:
                    obj.deleted_at = utcnow()
                session.add(obj)
            else:
                await session.delete(obj)

    async def restore(self, session: AsyncSession, id: Any) -> ModelT:
        if not self.soft_delete:
            raise TypeError(f"{self.model.__name__} tidak mendukung soft delete.")
        obj = await self.get_or_404(session, id, include_deleted=True)
        async with self._guard(session, "update"):
            if "is_deleted" in self.fields:
                obj.is_deleted = False
            if "deleted_at" in self.fields:
                obj.deleted_at = None
            session.add(obj)
        await session.refresh(obj)
        return obj
