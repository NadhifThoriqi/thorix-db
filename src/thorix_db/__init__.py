"""thorix-db: toolkit backend async-first & type-safe untuk FastAPI + SQLModel.

Modul:
  * ``thorix_db.dbkit``  — Database, DatabaseSettings (session factory multi-engine)
  * ``thorix_db.crud``   — CRUDRepository, Page
  * ``thorix_db.sqlio``  — export_table / import_table / stream_csv / stream_json
  * ``thorix_db.audit``  — TimestampMixin, SoftDeleteMixin, AuditedMixin, AuditLog
  * ``thorix_db.web``    — install_error_handlers (FastAPI)

``thorix_db.audit`` sengaja tidak diimpor otomatis agar tabel ``audit_log`` tidak ikut
terbuat di proyek yang tidak memakainya.
"""

from thorix_db.crud import CRUDRepository, Page
from thorix_db.dbkit import (
    Database,
    DatabaseConnectionError,
    DatabaseSettings,
    UnsupportedDialectError,
    normalize_url,
)
from thorix_db.errors import (
    DuplicateError,
    ImportDataError,
    IntegrityViolationError,
    InvalidQueryError,
    InvalidReferenceError,
    NotFoundError,
    NullViolationError,
    ReferencedError,
    RepositoryError,
    translate_db_error,
)
from thorix_db.sqlio import ImportResult, export_table, import_table, stream_csv, stream_json

__version__ = "0.1.0"

__all__ = [
    "CRUDRepository",
    "Database",
    "DatabaseConnectionError",
    "DatabaseSettings",
    "DuplicateError",
    "ImportDataError",
    "ImportResult",
    "IntegrityViolationError",
    "InvalidQueryError",
    "InvalidReferenceError",
    "NotFoundError",
    "NullViolationError",
    "Page",
    "ReferencedError",
    "RepositoryError",
    "UnsupportedDialectError",
    "export_table",
    "import_table",
    "normalize_url",
    "stream_csv",
    "stream_json",
    "translate_db_error",
]
