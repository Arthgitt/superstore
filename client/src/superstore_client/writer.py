"""Collect single rows into batches."""

from __future__ import annotations

import threading
import uuid
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from .client import Superstore


class BatchWriter:
    """Buffers rows and appends them batch by batch.

    Every append becomes a file and a commit, so one append per row is slow.
    The writer sends a batch when it holds batch_rows rows, on flush(), and
    when its `with` block ends. Rows still in the buffer are lost if the
    process dies. Safe to share between threads.

    If sending fails, the error is raised and the batch is kept. The next
    flush() sends the same batch with the same idempotency key, so its rows
    can not be stored twice.
    """

    def __init__(self, db: Superstore, table: str, batch_rows: int = 1000):
        if batch_rows < 1:
            raise ValueError("batch_rows must be at least 1")
        self._db, self._table, self._batch_rows = db, table, batch_rows
        self._buffer: list[dict[str, Any]] = []
        self._unsent: tuple[str, list[dict[str, Any]]] | None = None  # a batch whose append has not succeeded
        self._lock = threading.Lock()

    def write(self, row: Mapping[str, Any]) -> None:
        with self._lock:
            self._buffer.append(dict(row))  # a copy, so the caller can reuse theirs
            if len(self._buffer) >= self._batch_rows:
                self._flush()

    def flush(self) -> None:
        """Send everything written so far."""
        with self._lock:
            self._flush()

    @property
    def pending(self) -> int:
        """Rows not yet confirmed by the server."""
        with self._lock:
            return len(self._buffer) + (len(self._unsent[1]) if self._unsent else 0)

    def _flush(self) -> None:
        while self._unsent or self._buffer:
            if self._unsent is None:
                self._unsent = (uuid.uuid4().hex, self._buffer)
                self._buffer = []
            key, rows = self._unsent
            self._db.append(self._table, rows, idempotency_key=key)
            self._unsent = None

    def __enter__(self) -> BatchWriter:
        return self

    def __exit__(self, *exc: object) -> None:
        self.flush()
