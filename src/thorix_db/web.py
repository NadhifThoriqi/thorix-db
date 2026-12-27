"""thorix_db.web — integrasi FastAPI (butuh ``pip install thorix-db[fastapi]``)."""

from __future__ import annotations

from typing import cast

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from thorix_db.errors import RepositoryError

__all__ = ["install_error_handlers"]


def install_error_handlers(app: FastAPI) -> None:
    """Ubah semua ``RepositoryError`` menjadi JSON dengan status HTTP yang tepat (400/404/409)."""

    async def _handler(_request: Request, exc: Exception) -> JSONResponse:
        err = cast(RepositoryError, exc)
        return JSONResponse(status_code=err.status_code, content=err.to_dict())

    app.add_exception_handler(RepositoryError, _handler)
