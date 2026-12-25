"""The read gateway's local copies of data files.

Files are immutable, so a copy never goes stale. Once the copies take more
than max_bytes, the ones not used for the longest time are deleted, except
those a running query still needs: DuckDB opens files while it runs, so a
file must stay until the query is done. If running queries need more than
max_bytes between them, the cache is larger for that long.
"""

from __future__ import annotations

import os
import threading
from collections import Counter, OrderedDict
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from typing import Iterator

from . import metrics
from .blob import BlobStore
from .meta import DataFile


class Lease:
    """The files one query uses."""

    def __init__(self, cache: FileCache):
        self._cache = cache
        self.keys: list[str] = []

    def fetch(self, files: list[DataFile]) -> list[str]:
        """Local paths of files, downloaded where needed."""
        for f in files:  # before any download: from here on nothing deletes them
            self._cache._pin(f.key)
            self.keys.append(f.key)
        return list(self._cache._pool.map(lambda f: self._cache._ensure(f.key), files))


class FileCache:
    def __init__(self, root: str, blobs: BlobStore, max_bytes: int = 10 << 30):
        self.root = os.path.abspath(root)
        self.blobs = blobs
        self.max_bytes = max_bytes
        self._pool = ThreadPoolExecutor(max_workers=8, thread_name_prefix="cache")
        self._lock = threading.Lock()
        self._files: OrderedDict[str, int] = OrderedDict()  # key -> size, least recently used first
        self._bytes = 0
        self._pins: Counter[str] = Counter()
        self._downloads: dict[str, Future] = {}
        os.makedirs(self.root, exist_ok=True)
        self._scan()
        metrics.CACHE_LIMIT.set(max_bytes)
        with self._lock:
            self._evict()

    def _scan(self) -> None:
        """Take over what an earlier process left, oldest first."""
        found = []
        for d, _, names in os.walk(os.path.join(self.root, "tables")):
            for n in names:
                path = os.path.join(d, n)
                if n.startswith(".dl-"):  # a download that was cut off
                    os.unlink(path)
                else:
                    st = os.stat(path)
                    found.append((st.st_mtime, os.path.relpath(path, self.root), st.st_size))
        for _, key, size in sorted(found):
            self._files[key] = size
            self._bytes += size

    def _path(self, key: str) -> str:
        path = os.path.abspath(os.path.join(self.root, key))
        if not path.startswith(self.root + os.sep):
            raise ValueError(f"bad file key {key!r}")
        return path

    @contextmanager
    def lease(self) -> Iterator[Lease]:
        lease = Lease(self)
        try:
            yield lease
        finally:
            with self._lock:
                for key in lease.keys:
                    self._pins[key] -= 1
                    if not self._pins[key]:
                        del self._pins[key]
                self._evict()

    def _pin(self, key: str) -> None:
        with self._lock:
            self._pins[key] += 1

    def _ensure(self, key: str) -> str:
        path = self._path(key)
        with self._lock:
            if key in self._files:
                self._files.move_to_end(key)
                return path
            download = self._downloads.get(key)
            mine = download is None
            if mine:
                download = self._downloads[key] = Future()
        if not mine:  # another query is fetching it
            download.result()
            return path
        try:
            self.blobs.download(key, path)
            size = os.path.getsize(path)
        except BaseException as e:
            with self._lock:
                del self._downloads[key]
            download.set_exception(e)
            raise
        with self._lock:
            del self._downloads[key]
            self._files[key] = size
            self._bytes += size
            self._evict()
        download.set_result(None)
        return path

    def _evict(self) -> None:
        """Called with the lock held."""
        if self._bytes > self.max_bytes:
            for key in [k for k in self._files if k not in self._pins]:
                try:
                    os.unlink(self._path(key))
                except FileNotFoundError:
                    pass
                self._bytes -= self._files.pop(key)
                metrics.CACHE_EVICTED.inc()
                if self._bytes <= self.max_bytes:
                    break
        metrics.CACHE_BYTES.set(self._bytes)
