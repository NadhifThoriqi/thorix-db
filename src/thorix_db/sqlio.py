"""thorix_db.sqlio — export/import tabel ke CSV, JSON, XLSX (streaming, type casting, auto-create).

XLSX membutuhkan ``pip install thorix-db[io]``.
"""

from __future__ import annotations

import csv
import io
import json
import re
import uuid
from collections.abc import AsyncIterator, Callable, Generator, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time
from decimal import Decimal, InvalidOperation
from enum import Enum
from itertools import chain, islice
from pathlib import Path
from typing import Any, BinaryIO, Literal, Protocol, Self, TypeAlias, cast

from sqlalchemy import (
    BigInteger,
    Boolean,
    Column,
    Connection,
    Date,
    DateTime,
    Float,
    Integer,
    MetaData,
    Row,
    String,
    Table,
    Text,
    TypeDecorator,
    literal_column,
    text,
)
from sqlalchemy import inspect as sa_inspect
from sqlalchemy import select as sa_select
from sqlalchemy import table as sa_table
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncResult
from sqlalchemy.sql import Select
from sqlalchemy.sql.elements import TextClause
from sqlalchemy.types import TypeEngine
from sqlmodel import SQLModel
from sqlmodel.ext.asyncio.session import AsyncSession

from thorix_db._util import table_of
from thorix_db.errors import ImportDataError, translate_db_error

__all__ = [
    "ImportResult",
    "RowIssue",
    "export_table",
    "import_table",
    "stream_csv",
    "stream_json",
]

Fmt: TypeAlias = Literal["csv", "json", "xlsx"]
Kind: TypeAlias = Literal["int", "float", "decimal", "bool", "date", "datetime", "time", "uuid", "json", "str", "any"]
ExportSource: TypeAlias = type[SQLModel] | str | Select[Any] | TextClause
FileDest: TypeAlias = str | Path | BinaryIO
FileSource: TypeAlias = str | Path | bytes | BinaryIO
ImportSource: TypeAlias = FileSource | Sequence[Mapping[str, Any]]

DEFAULT_NULL_VALUES: tuple[str, ...] = ("", "null", "NULL")
_XLSX_MAX_ROWS = 1_048_575
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$")


# =============================================================================
# Serialisasi nilai
# =============================================================================
def _json_default(o: Any) -> Any:
    if isinstance(o, (datetime, date, time)):
        return o.isoformat()
    if isinstance(o, (Decimal, uuid.UUID)):
        return str(o)
    if isinstance(o, (bytes, bytearray)):
        return bytes(o).hex()
    if isinstance(o, Enum):
        return o.value
    if isinstance(o, (set, frozenset)):
        return list(cast(Any, o))
    raise TypeError(f"Tipe {type(o).__name__} tidak bisa diserialisasi ke JSON")


def _csv_cell(v: Any) -> Any:
    if v is None:
        return ""
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (datetime, date, time)):
        return v.isoformat()
    if isinstance(v, (bytes, bytearray)):
        return bytes(v).hex()
    if isinstance(v, (dict, list)):
        return json.dumps(v, ensure_ascii=False, default=_json_default)
    if isinstance(v, Enum):
        return v.value
    if isinstance(v, str) and v.startswith(("=", "+", "-", "@", "\t", "\r")):
        return f"'{v}"
    return v


class _Encoder(Protocol):
    def head(self, columns: list[str]) -> bytes: ...
    def body(self, rows: Sequence[Sequence[Any]]) -> bytes: ...
    def tail(self) -> bytes: ...


class _CsvEncoder:
    def __init__(self, *, delimiter: str, include_header: bool, bom: bool) -> None:
        self._buf = io.StringIO()
        self._writer = csv.writer(self._buf, delimiter=delimiter, lineterminator="\n")
        self._header = include_header
        self._bom = bom

    def _drain(self) -> bytes:
        data = self._buf.getvalue().encode("utf-8")
        self._buf.seek(0)
        self._buf.truncate(0)
        return data

    def head(self, columns: list[str]) -> bytes:
        if self._header:
            self._writer.writerow(columns)
        out = self._drain()
        return b"\xef\xbb\xbf" + out if self._bom else out

    def body(self, rows: Sequence[Sequence[Any]]) -> bytes:
        for row in rows:
            self._writer.writerow([_csv_cell(v) for v in row])
        return self._drain()

    def tail(self) -> bytes:
        return b""


class _JsonEncoder:
    def __init__(self, *, ndjson: bool) -> None:
        self._ndjson = ndjson
        self._cols: list[str] = []
        self._started = False

    def head(self, columns: list[str]) -> bytes:
        self._cols = columns
        return b"" if self._ndjson else b"[\n"

    def body(self, rows: Sequence[Sequence[Any]]) -> bytes:
        items = [
            json.dumps(dict(zip(self._cols, row, strict=True)), ensure_ascii=False, default=_json_default)
            for row in rows
        ]
        if not items:
            return b""
        if self._ndjson:
            return ("\n".join(items) + "\n").encode("utf-8")
        sep = ",\n" if self._started else ""
        self._started = True
        return (sep + ",\n".join(items)).encode("utf-8")

    def tail(self) -> bytes:
        return b"" if self._ndjson else b"\n]\n"


# =============================================================================
# Export
# =============================================================================
def _build_statement(source: ExportSource) -> Any:
    if isinstance(source, str):
        if _IDENT.match(source):
            schema, _, name = source.rpartition(".")
            return sa_select(cast(Any, literal_column("*"))).select_from(sa_table(name, schema=schema or None))
        if re.match(r"^\s*(select|with)\b", source, re.IGNORECASE):
            return text(source)  # SQL mentah: tanggung jawab pemanggil (jangan dari input user)
        raise ValueError("source string harus nama tabel (mis. 'hero') atau query SELECT.")
    if isinstance(source, type):
        return sa_select(table_of(source))
    return source


class _RowStream:
    """Membuka cursor streaming dan memberi potongan baris (hemat memori)."""

    def __init__(
        self,
        session: AsyncSession,
        source: ExportSource,
        params: Mapping[str, Any] | None,
        chunk_size: int,
    ) -> None:
        self._session = session
        self._source = source
        self._params = params
        self._chunk = chunk_size
        self._result: AsyncResult[Any] | None = None
        self.columns: list[str] = []

    async def __aenter__(self) -> Self:
        self._result = await self._session.stream(_build_statement(self._source), self._params)
        self.columns = list(self._result.keys())
        return self

    async def __aexit__(self, *_exc: object) -> None:
        if self._result is not None:
            await self._result.close()

    def chunks(self) -> AsyncIterator[Sequence[Row[Any]]]:
        assert self._result is not None
        return self._result.partitions(self._chunk)


async def _stream(
    encoder: _Encoder,
    session: AsyncSession,
    source: ExportSource,
    params: Mapping[str, Any] | None,
    chunk_size: int,
) -> AsyncIterator[bytes]:
    async with _RowStream(session, source, params, chunk_size) as rs:
        yield encoder.head(rs.columns)
        async for chunk in rs.chunks():
            yield encoder.body(chunk)
        yield encoder.tail()


def stream_csv(
    session: AsyncSession,
    source: ExportSource,
    *,
    params: Mapping[str, Any] | None = None,
    chunk_size: int = 1000,
    delimiter: str = ",",
    include_header: bool = True,
    utf8_bom: bool = False,
) -> AsyncIterator[bytes]:
    """Generator byte CSV — cocok untuk ``StreamingResponse``.

    Catatan: session harus tetap terbuka selama streaming. Di FastAPI, buka session di dalam
    generator Anda sendiri (``async with db.session(commit=False)``) bila perlu.
    """
    enc = _CsvEncoder(delimiter=delimiter, include_header=include_header, bom=utf8_bom)
    return _stream(enc, session, source, params, chunk_size)


def stream_json(
    session: AsyncSession,
    source: ExportSource,
    *,
    params: Mapping[str, Any] | None = None,
    chunk_size: int = 1000,
    ndjson: bool = False,
) -> AsyncIterator[bytes]:
    """Generator byte JSON (array, atau NDJSON bila ``ndjson=True``)."""
    return _stream(_JsonEncoder(ndjson=ndjson), session, source, params, chunk_size)


_EXT_FMT: dict[str, Fmt] = {".csv": "csv", ".json": "json", ".ndjson": "json", ".jsonl": "json", ".xlsx": "xlsx"}


def _fmt_from_path(path: str | Path) -> Fmt | None:
    return _EXT_FMT.get(Path(path).suffix.lower())


@contextmanager
def _open_dest(dest: FileDest) -> Generator[BinaryIO, None, None]:
    if isinstance(dest, (str, Path)):
        with Path(dest).open("wb") as fh:
            yield fh
    else:
        yield dest


def _xlsx_cell(v: Any, illegal: re.Pattern[str]) -> Any:
    if v is None or isinstance(v, (bool, int, float, Decimal, date)):
        if isinstance(v, datetime) and v.tzinfo is not None:
            return v.astimezone(UTC).replace(tzinfo=None)
        return v
    if isinstance(v, time):
        return v.replace(tzinfo=None)
    if isinstance(v, str):
        return illegal.sub("", v)
    if isinstance(v, (bytes, bytearray)):
        return bytes(v).hex()
    if isinstance(v, (dict, list)):
        return illegal.sub("", json.dumps(v, ensure_ascii=False, default=_json_default))
    if isinstance(v, Enum):
        return str(v.value)
    return str(v)


def _need_openpyxl() -> Any:
    try:
        import openpyxl
    except ImportError as exc:  # pragma: no cover
        raise ImportError("Format XLSX butuh openpyxl: pip install 'thorix-db[io]'") from exc
    return openpyxl


async def _export_xlsx(
    session: AsyncSession,
    source: ExportSource,
    dest: FileDest,
    params: Mapping[str, Any] | None,
    chunk_size: int,
    sheet_name: str,
) -> int:
    openpyxl = _need_openpyxl()
    from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE

    wb = openpyxl.Workbook(write_only=True)
    ws = wb.create_sheet(title=sheet_name[:31])
    total = 0
    async with _RowStream(session, source, params, chunk_size) as rs:
        ws.append(rs.columns)
        async for chunk in rs.chunks():
            for row in chunk:
                total += 1
                if total > _XLSX_MAX_ROWS:
                    raise ValueError("Jumlah baris melebihi batas Excel; gunakan format CSV.")
                ws.append([_xlsx_cell(v, ILLEGAL_CHARACTERS_RE) for v in row])
    wb.save(str(dest) if isinstance(dest, (str, Path)) else dest)
    return total


async def export_table(
    session: AsyncSession,
    source: ExportSource,
    dest: FileDest,
    *,
    fmt: Fmt | None = None,
    params: Mapping[str, Any] | None = None,
    chunk_size: int = 1000,
    delimiter: str = ",",
    include_header: bool = True,
    utf8_bom: bool = False,
    ndjson: bool = False,
    sheet_name: str = "data",
) -> int:
    """Ekspor tabel/query ke file. Mengembalikan jumlah baris.

    ``source`` bisa: class SQLModel, nama tabel (``"hero"`` / ``"schema.hero"``),
    ``select(...)`` SQLAlchemy, atau string ``SELECT ...``.
    ``fmt`` otomatis dari ekstensi file (.csv/.json/.xlsx) bila ``dest`` berupa path.
    """
    resolved = fmt or (_fmt_from_path(dest) if isinstance(dest, (str, Path)) else None)
    if resolved is None:
        raise ValueError("Format tidak bisa ditebak; isi parameter fmt='csv'|'json'|'xlsx'.")
    if resolved == "xlsx":
        return await _export_xlsx(session, source, dest, params, chunk_size, sheet_name)

    encoder: _Encoder = (
        _CsvEncoder(delimiter=delimiter, include_header=include_header, bom=utf8_bom)
        if resolved == "csv"
        else _JsonEncoder(ndjson=ndjson)
    )
    total = 0
    with _open_dest(dest) as out:
        async with _RowStream(session, source, params, chunk_size) as rs:
            out.write(encoder.head(rs.columns))
            async for chunk in rs.chunks():
                out.write(encoder.body(chunk))
                total += len(chunk)
            out.write(encoder.tail())
    return total


# =============================================================================
# Type casting
# =============================================================================
_TRUE = frozenset({"true", "t", "yes", "y", "ya", "1", "on", "benar"})
_FALSE = frozenset({"false", "f", "no", "n", "tidak", "0", "off", "salah"})
_BOOL_WORDS = frozenset({"true", "false", "yes", "no", "ya", "tidak"})
_INT_RE = re.compile(r"^[+-]?(0|[1-9]\d*)$")  # "007" sengaja bukan int (kode/telepon/NIS)
_FLOAT_RE = re.compile(r"^[+-]?((0|[1-9]\d*)(\.\d*)?|\.\d+)([eE][+-]?\d+)?$")
_DT_FORMATS = (
    "%d/%m/%Y %H:%M:%S", "%d/%m/%Y %H:%M", "%d/%m/%Y",
    "%d-%m-%Y %H:%M:%S", "%d-%m-%Y", "%Y/%m/%d %H:%M:%S", "%Y/%m/%d",
)  # fmt: skip


def _parse_dt(s: str) -> datetime | None:
    s = s.strip()
    try:
        dt = datetime.fromisoformat(s)
    except ValueError:
        dt = None
        for f in _DT_FORMATS:
            try:
                dt = datetime.strptime(s, f)
                break
            except ValueError:
                continue
    if dt is not None and dt.tzinfo is not None:
        dt = dt.astimezone(UTC).replace(tzinfo=None)
    return dt


def _unwrap(t: TypeEngine[Any]) -> TypeEngine[Any]:
    while isinstance(t, TypeDecorator):
        t = cast(TypeEngine[Any], t.impl)
    return t


def _is_tz_aware(sa_type: TypeEngine[Any]) -> bool:
    return bool(getattr(_unwrap(sa_type), "timezone", False))


def _kind_of(sa_type: TypeEngine[Any]) -> Kind:
    t = _unwrap(sa_type)
    try:
        py: type = t.python_type
    except NotImplementedError:
        return "any"
    if issubclass(py, Enum):
        return "any"
    for base, kind in (
        (bool, "bool"), (int, "int"), (float, "float"), (Decimal, "decimal"),
        (datetime, "datetime"), (date, "date"), (time, "time"), (uuid.UUID, "uuid"),
        (str, "str"), (dict, "json"), (list, "json"),
    ):  # fmt: skip
        if issubclass(py, base):
            return cast(Kind, kind)
    return "any"


def _cast(value: Any, kind: Kind, nulls: frozenset[str]) -> Any:
    if value is None:
        return None
    if isinstance(value, str) and value.strip() in nulls:
        return None
    if kind == "any":
        return value
    if kind == "str":
        if isinstance(value, str):
            return value
        if isinstance(value, float) and value.is_integer():
            return str(int(value))
        return str(value)
    if kind == "int":
        if isinstance(value, (bool, int)):
            return int(value)
        if isinstance(value, float):
            if value.is_integer():
                return int(value)
            raise ValueError("bukan bilangan bulat")
        d = Decimal(str(value).strip())
        if d != d.to_integral_value():
            raise ValueError("bukan bilangan bulat")
        return int(d)
    if kind == "float":
        return float(value) if not isinstance(value, str) else float(value.strip())
    if kind == "decimal":
        return Decimal(str(value).strip())
    if kind == "bool":
        if isinstance(value, bool):
            return value
        s = str(value).strip().lower()
        if s in _TRUE or value == 1:
            return True
        if s in _FALSE or value == 0:
            return False
        raise ValueError("bukan nilai boolean")
    if kind in ("datetime", "date"):
        dt: datetime | None
        if isinstance(value, datetime):
            dt = value
        elif isinstance(value, date):
            dt = datetime.combine(value, time.min)
        else:
            dt = _parse_dt(str(value))
        if dt is None:
            raise ValueError("format tanggal tidak dikenali")
        return dt if kind == "datetime" else dt.date()
    if kind == "time":
        return value if isinstance(value, time) else time.fromisoformat(str(value).strip())
    if kind == "uuid":
        return value if isinstance(value, uuid.UUID) else uuid.UUID(str(value).strip())
    if kind == "json":
        return json.loads(value) if isinstance(value, str) else value
    return value


class _CastError(Exception):
    def __init__(self, column: str, value: Any, kind: str, reason: str) -> None:
        self.column, self.value, self.kind, self.reason = column, value, kind, reason
        super().__init__(f"{column}: {reason}")


# --- inferensi tipe untuk auto-create table ----------------------------------
def _present(values: Sequence[Any], nulls: frozenset[str]) -> list[Any]:
    return [v for v in values if not (v is None or (isinstance(v, str) and v.strip() in nulls))]


def _is_bool(v: Any) -> bool:
    return isinstance(v, bool) or (isinstance(v, str) and v.strip().lower() in _BOOL_WORDS)


def _is_int(v: Any) -> bool:
    if isinstance(v, bool):
        return False
    if isinstance(v, int):
        return True
    return isinstance(v, str) and bool(_INT_RE.match(v.strip()))


def _is_float(v: Any) -> bool:
    if isinstance(v, bool):
        return False
    if isinstance(v, (int, float)):
        return True
    return isinstance(v, str) and bool(_FLOAT_RE.match(v.strip()))


def _as_dt(v: Any) -> datetime | None:
    if isinstance(v, datetime):
        return v
    if isinstance(v, date):
        return datetime.combine(v, time.min)
    if isinstance(v, str) and re.search(r"[-/:]", v):
        return _parse_dt(v)
    return None


def _infer_kind(values: Sequence[Any], nulls: frozenset[str]) -> Kind:
    vals = _present(values, nulls)
    if not vals:
        return "str"
    if all(_is_bool(v) for v in vals):
        return "bool"
    if all(_is_int(v) for v in vals):
        return "int"
    if all(_is_float(v) for v in vals):
        return "float"
    parsed = [_as_dt(v) for v in vals]
    if all(p is not None for p in parsed):
        return "date" if all(p.time() == time.min for p in parsed if p) else "datetime"
    return "str"


def _sa_type_for(kind: Kind, values: Sequence[Any], nulls: frozenset[str]) -> TypeEngine[Any]:
    vals = _present(values, nulls)
    if kind == "int":
        big = any(abs(int(Decimal(str(v).strip()))) >= 2**31 for v in vals)
        return BigInteger() if big else Integer()
    if kind == "float":
        return Float()
    if kind == "bool":
        return Boolean()
    if kind == "date":
        return Date()
    if kind == "datetime":
        return DateTime()
    longest = max((len(str(v)) for v in vals), default=0)
    return String(255) if longest <= 100 else Text()


def _norm_name(name: str) -> str:
    n = re.sub(r"\W+", "_", name.strip(), flags=re.UNICODE).strip("_").lower()
    n = re.sub(r"[^a-z0-9_]", "", n)
    if not n:
        n = "col"
    return f"c_{n}" if n[0].isdigit() else n


# =============================================================================
# Pembacaan file
# =============================================================================
Record: TypeAlias = tuple[int, dict[str, Any]]


def _sniff_format(head: bytes) -> Fmt:
    if head.startswith(b"PK"):
        return "xlsx"
    if head.lstrip(b"\xef\xbb\xbf \t\r\n")[:1] in (b"[", b"{"):
        return "json"
    return "csv"


def _iter_csv(f: BinaryIO, delimiter: str | None, encoding: str) -> Iterator[Record]:
    text_io = io.TextIOWrapper(f, encoding=encoding, newline="")
    try:
        sample = text_io.read(4096)
        text_io.seek(0)
        delim = delimiter
        if delim is None:
            try:
                delim = csv.Sniffer().sniff(sample, delimiters=",;\t|").delimiter
            except csv.Error:
                delim = ","
        reader = csv.reader(text_io, delimiter=delim)
        headers = next(reader, None)
        if headers is None:
            return
        headers = [h.strip() for h in headers]
        for rownum, row in enumerate(reader, start=2):
            if not any(c.strip() for c in row):
                continue
            yield rownum, {h: (row[i] if i < len(row) else None) for i, h in enumerate(headers) if h}
    finally:
        text_io.detach()


def _iter_json(f: BinaryIO) -> Iterator[Record]:
    content = f.read().decode("utf-8-sig")
    stripped = content.lstrip()
    items: list[Any]
    if stripped.startswith("["):
        items = json.loads(stripped)
    else:
        items = [json.loads(line) for line in content.splitlines() if line.strip()]
    for i, obj in enumerate(items, start=1):
        if not isinstance(obj, dict):
            raise ImportDataError(f"Baris {i}: setiap entri JSON harus berupa objek.")
        yield i, cast(dict[str, Any], obj)


def _iter_xlsx(f: BinaryIO, sheet: str | None) -> Iterator[Record]:
    openpyxl = _need_openpyxl()
    wb = openpyxl.load_workbook(f, read_only=True, data_only=True)
    try:
        ws = wb[sheet] if sheet else wb.active
        if ws is None:
            return
        rows = ws.iter_rows(values_only=True)
        header_row = next(rows, None)
        if header_row is None:
            return
        headers = [str(h).strip() if h is not None else "" for h in header_row]
        for rownum, row in enumerate(rows, start=2):
            if all(v is None or (isinstance(v, str) and not v.strip()) for v in row):
                continue
            yield rownum, {h: (row[i] if i < len(row) else None) for i, h in enumerate(headers) if h}
    finally:
        wb.close()


@contextmanager
def _open_records(
    source: ImportSource,
    fmt: Fmt | None,
    sheet: str | None,
    delimiter: str | None,
    encoding: str,
) -> Generator[Iterator[Record], None, None]:
    if not isinstance(source, (str, Path, bytes, bytearray)) and not hasattr(source, "read"):
        records = cast(Sequence[Mapping[str, Any]], source)
        yield iter((i, dict(r)) for i, r in enumerate(records, start=1))
        return

    handle: BinaryIO
    close = False
    resolved = fmt
    if isinstance(source, (str, Path)):
        handle, close = Path(source).open("rb"), True  # noqa: SIM115 - ditutup di blok finally
        resolved = resolved or _fmt_from_path(source)
    elif isinstance(source, (bytes, bytearray)):
        handle = io.BytesIO(bytes(source))
    else:
        handle = cast(BinaryIO, source)
    try:
        if not handle.seekable():
            handle = io.BytesIO(handle.read())
        if resolved is None:
            head = handle.read(4096)
            handle.seek(0)
            resolved = _sniff_format(head)
        if resolved == "csv":
            yield _iter_csv(handle, delimiter, encoding)
        elif resolved == "json":
            yield _iter_json(handle)
        else:
            yield _iter_xlsx(handle, sheet)
    finally:
        if close:
            handle.close()


# =============================================================================
# Import
# =============================================================================
@dataclass
class RowIssue:
    row: int
    column: str | None
    value: Any
    message: str


@dataclass
class ImportResult:
    table: str
    inserted: int = 0
    skipped: int = 0
    created_table: bool = False
    columns: list[str] = field(default_factory=lambda: [])  # noqa: PIE807 - lambda menjaga inferensi tipe di pyright strict
    ignored_columns: list[str] = field(default_factory=lambda: [])  # noqa: PIE807 - lambda menjaga inferensi tipe di pyright strict
    errors: list[RowIssue] = field(default_factory=lambda: [])  # noqa: PIE807 - lambda menjaga inferensi tipe di pyright strict


def _split_schema(name: str) -> tuple[str | None, str]:
    schema, _, tname = name.rpartition(".")
    return (schema or None), tname


async def _load_table(conn: AsyncConnection, name: str) -> Table | None:
    schema, tname = _split_schema(name)

    def _do(sync_conn: Connection) -> Table | None:
        if not sa_inspect(sync_conn).has_table(tname, schema=schema):
            return None
        return Table(tname, MetaData(), schema=schema, autoload_with=sync_conn)

    return await conn.run_sync(_do)


def _model_defaults(model: type[SQLModel], skip: set[str], table: Table) -> dict[str, Callable[[], Any]]:
    """Default Python (``default``/``default_factory``) tidak dijalankan oleh Core insert → isi manual."""
    out: dict[str, Callable[[], Any]] = {}
    for name, f in model.model_fields.items():
        if name in skip or name not in table.c or table.c[name].primary_key or f.is_required():
            continue
        if f.default_factory is not None:
            out[name] = cast(Callable[[], Any], f.default_factory)
        elif f.default is not None:
            out[name] = (lambda v=f.default: v)
    return out


def _record(result: ImportResult, issue: RowIssue, max_errors: int) -> None:
    if len(result.errors) < max_errors:
        result.errors.append(issue)


async def _insert_batch(
    conn: AsyncConnection,
    table: Table,
    batch: list[tuple[int, dict[str, Any]]],
    on_error: Literal["raise", "skip"],
    result: ImportResult,
    max_errors: int,
) -> None:
    rows = [r for _, r in batch]
    if on_error == "raise":
        try:
            await conn.execute(table.insert(), rows)
        except DBAPIError as exc:
            translated = translate_db_error(exc, operation="import")
            if translated is None:
                raise
            translated.detail["rows"] = f"{batch[0][0]}-{batch[-1][0]}"
            raise translated from exc
        result.inserted += len(rows)
        return
    try:
        async with conn.begin_nested():
            await conn.execute(table.insert(), rows)
        result.inserted += len(rows)
        return
    except DBAPIError:
        pass  # coba satu per satu untuk menemukan baris bermasalah
    for rownum, row in batch:
        try:
            async with conn.begin_nested():
                await conn.execute(table.insert(), [row])
            result.inserted += 1
        except DBAPIError as exc:
            result.skipped += 1
            translated = translate_db_error(exc, operation="import")
            msg = translated.message if translated else str(exc.orig or exc).splitlines()[0]
            _record(result, RowIssue(rownum, None, None, msg), max_errors)


async def import_table(
    session: AsyncSession,
    source: ImportSource,
    target: type[SQLModel] | str,
    *,
    fmt: Fmt | None = None,
    create_table: bool = False,
    sheet: str | None = None,
    batch_size: int = 1000,
    on_error: Literal["raise", "skip"] = "raise",
    null_values: Sequence[str] = DEFAULT_NULL_VALUES,
    sample_size: int = 1000,
    delimiter: str | None = None,
    encoding: str = "utf-8-sig",
    primary_key: str | None = None,
    fill_defaults: bool = True,
    max_errors: int = 100,
) -> ImportResult:
    """Impor CSV/JSON/XLSX (path, bytes, file object, atau list of dict) ke tabel.

    * Tipe dikonversi otomatis mengikuti kolom tabel (``"12"``→int, ``"ya"``→True, tanggal ISO atau dd/mm/yyyy).
    * ``create_table=True``: bila tabel belum ada, dibuat dari inferensi tipe data file
      (nama kolom dirapikan jadi snake_case; ``id`` auto-increment ditambahkan bila tidak ada).
    * ``on_error="skip"``: baris bermasalah dilewati & dicatat di ``result.errors``;
      ``"raise"`` (default): berhenti dengan ``ImportDataError``/error terstruktur.
    * Tidak melakukan commit — commit oleh ``db.session()``. Insert via Core (cepat), sehingga
      event ORM seperti audit log tidak terpicu.
    """
    nulls = frozenset(null_values)
    conn = await session.connection()
    name = target if isinstance(target, str) else table_of(target).name
    result = ImportResult(table=name)

    with _open_records(source, fmt, sheet, delimiter, encoding) as records:
        head = list(islice(records, sample_size))
        if not head:
            return result
        stream = chain(head, records)

        headers: list[str] = []
        for _, rec in head:
            for k in rec:
                if k not in headers:
                    headers.append(k)

        # ---- tentukan tabel -------------------------------------------------
        table: Table | None
        if isinstance(target, str):
            table = await _load_table(conn, target)
        else:
            table = table_of(target)
            exists = await _load_table(conn, table.name) is not None
            if not exists:
                if not create_table:
                    raise ImportDataError(
                        f"Tabel '{table.name}' belum ada; jalankan create_all atau pakai create_table=True."
                    )
                await conn.run_sync(table.create, checkfirst=True)
                result.created_table = True

        colmap: dict[str, str] = {}  # header file -> nama kolom tabel
        if table is None:
            if not create_table:
                raise ImportDataError(
                    f"Tabel '{target}' tidak ditemukan. Gunakan create_table=True untuk membuatnya."
                )
            if not _IDENT.match(str(target)):
                raise ImportDataError(f"Nama tabel '{target}' tidak valid.")
            schema, tname = _split_schema(str(target))
            used: set[str] = set()
            columns: list[Column[Any]] = []
            pk_name = _norm_name(primary_key) if primary_key else None
            for h in headers:
                cname = _norm_name(h)
                base, i = cname, 2
                while cname in used:
                    cname, i = f"{base}_{i}", i + 1
                used.add(cname)
                colmap[h] = cname
                values = [rec.get(h) for _, rec in head]
                kind = _infer_kind(values, nulls)
                is_pk = cname == pk_name or (pk_name is None and cname == "id" and kind == "int")
                columns.append(
                    Column(cname, _sa_type_for(kind, values, nulls), primary_key=is_pk, nullable=not is_pk)
                )
            if not any(c.primary_key for c in columns):
                columns.insert(0, Column("id", Integer, primary_key=True, autoincrement=True))
            table = Table(tname, MetaData(), *columns, schema=schema)
            await conn.run_sync(table.create, checkfirst=True)
            result.created_table = True
        else:
            by_norm = {_norm_name(c.name): c.name for c in table.c}
            for h in headers:
                cname = by_norm.get(_norm_name(h))
                if cname is not None:
                    colmap[h] = cname
                else:
                    result.ignored_columns.append(h)
            if not colmap:
                raise ImportDataError(
                    "Tidak ada kolom file yang cocok dengan kolom tabel.",
                    detail={"file_columns": headers, "table_columns": [c.name for c in table.c]},
                )

        kinds: dict[str, Kind] = {c: _kind_of(table.c[c].type) for c in colmap.values()}
        aware = {c for c in colmap.values() if _is_tz_aware(table.c[c].type)}
        result.columns = list(colmap.values())
        defaults: dict[str, Callable[[], Any]] = (
            _model_defaults(target, set(colmap.values()), table)
            if fill_defaults and not isinstance(target, str)
            else {}
        )

        # ---- proses baris ---------------------------------------------------
        batch: list[tuple[int, dict[str, Any]]] = []
        for rownum, rec in stream:
            try:
                row: dict[str, Any] = {}
                for header, cname in colmap.items():
                    try:
                        cell = _cast(rec.get(header), kinds[cname], nulls)
                        if cname in aware and isinstance(cell, datetime) and cell.tzinfo is None:
                            cell = cell.replace(tzinfo=UTC)  # kolom aware: naive dianggap UTC
                        row[cname] = cell
                    except (ValueError, TypeError, InvalidOperation, json.JSONDecodeError) as exc:
                        reason = f"nilai {rec.get(header)!r} tidak bisa diubah ke {kinds[cname]}"
                        raise _CastError(cname, rec.get(header), kinds[cname], reason) from exc
            except _CastError as err:
                if on_error == "raise":
                    raise ImportDataError(
                        f"Baris {rownum}, kolom '{err.column}': {err.reason}.",
                        detail={"row": rownum, "column": err.column, "type": err.kind},
                    ) from err
                result.skipped += 1
                _record(result, RowIssue(rownum, err.column, err.value, err.reason), max_errors)
                continue
            for dname, factory in defaults.items():
                row[dname] = factory()
            batch.append((rownum, row))
            if len(batch) >= batch_size:
                await _insert_batch(conn, table, batch, on_error, result, max_errors)
                batch = []
        if batch:
            await _insert_batch(conn, table, batch, on_error, result, max_errors)

    return result
