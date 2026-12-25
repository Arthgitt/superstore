import os
import threading
import time

import pytest

from superstore.cache import FileCache
from superstore.meta import DataFile


class Blobs:
    """Files of 100 bytes each."""

    def __init__(self, delay: float = 0):
        self.delay, self.downloads = delay, []

    def download(self, key: str, path: str) -> None:
        self.downloads.append(key)
        time.sleep(self.delay)
        if "broken" in key:
            raise OSError("no such object")
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as f:
            f.write(b"x" * 100)


def files(*names: str) -> list[DataFile]:
    return [DataFile(f"tables/1/{n}", 1, 100) for n in names]


def cached(cache: FileCache) -> list[str]:
    on_disk = sorted(n for _, _, names in os.walk(cache.root) for n in names)
    assert on_disk == sorted(os.path.basename(k) for k in cache._files)
    assert cache._bytes == 100 * len(on_disk)
    return on_disk


def use(cache: FileCache, *names: str) -> None:
    with cache.lease() as lease:
        for path in lease.fetch(files(*names)):
            assert os.path.getsize(path) == 100


def test_least_recently_used_files_go_first(tmp_path):
    cache = FileCache(str(tmp_path), Blobs(), max_bytes=300)
    for name in "abc":
        use(cache, name)
    use(cache, "a")
    use(cache, "d")
    assert cached(cache) == ["a", "c", "d"]
    use(cache, "a", "c", "d")
    assert len(cache.blobs.downloads) == 4  # all from the cache


def test_files_of_running_queries_stay(tmp_path):
    cache = FileCache(str(tmp_path), Blobs(), max_bytes=200)
    with cache.lease() as slow:
        paths = slow.fetch(files("a", "b", "c"))  # more than fits
        use(cache, "d")
        use(cache, "e")
        assert all(os.path.exists(p) for p in paths)
    assert len(cached(cache)) == 2


def test_a_restart_takes_over_the_cache(tmp_path):
    use(FileCache(str(tmp_path), Blobs()), "a", "b", "c")
    for i, n in enumerate("cab"):
        os.utime(tmp_path / "tables/1" / n, (i, i))
    (tmp_path / "tables/1/.dl-half").write_bytes(b"x")
    assert cached(FileCache(str(tmp_path), Blobs(), max_bytes=200)) == ["a", "b"]


def test_one_download_for_many_queries_and_failures_can_be_retried(tmp_path):
    blobs = Blobs(delay=0.1)
    cache = FileCache(str(tmp_path), blobs)
    threads = [threading.Thread(target=use, args=(cache, "a")) for _ in range(6)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert blobs.downloads == ["tables/1/a"]
    for _ in range(2):
        with pytest.raises(OSError), cache.lease() as lease:
            lease.fetch(files("broken"))
    assert len(blobs.downloads) == 3 and not cache._pins and not cache._downloads


def test_many_queries_in_a_tiny_cache(tmp_path):
    """Eviction races with queries: no query may ever lose a file it uses."""
    cache = FileCache(str(tmp_path), Blobs(), max_bytes=200)
    errors = []

    def query(n: int) -> None:
        try:
            for i in range(60):
                use(cache, *{str((n + i) % 7), str((n * i) % 7), str(i % 7)})
        except Exception as e:  # noqa: BLE001
            errors.append(e)

    threads = [threading.Thread(target=query, args=(n,)) for n in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert not errors
    assert len(cached(cache)) <= 2
