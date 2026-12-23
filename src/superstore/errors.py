"""HTTP answers for failures that are nobody's bug."""

from __future__ import annotations

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from .db import MetadataUnavailable


def answer_503_when_unavailable(app: FastAPI) -> None:
    @app.exception_handler(MetadataUnavailable)
    def unavailable(_req: Request, exc: MetadataUnavailable) -> JSONResponse:
        # The cause stays in the server's log; it can name internal hosts.
        return JSONResponse({"detail": "the metadata store is unavailable; try again with the same idempotency key"
                             if _req.method == "POST" else "the metadata store is unavailable; try again"},
                            status_code=503, headers={"Retry-After": "5"})
