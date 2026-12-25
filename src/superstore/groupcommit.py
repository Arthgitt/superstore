"""Group commit for staged appends.

Every append to a table updates that table's row in the metadata store, so
appends to one table cannot commit in parallel: each waits for the one
before it to finish its consensus round trip. Throughput to a single table is
capped at roughly 1 / commit latency, however many writers there are.

Group commit removes the cap without giving up ordering. Concurrent appends
to the same table queue up; whichever caller finds no commit in flight
becomes the leader and commits everything queued in ONE transaction, then
hands each waiter its sequence number. While that transaction is in flight,
new arrivals queue for the next group. There is no timer and no artificial
delay: under light load every group has one member and behaves exactly like
a plain commit; under heavy load groups grow on their own.
"""

from __future__ import annotations

import threading
from concurrent.futures import Future
from dataclasses import dataclass, field

from .meta import DataFile, MetaStore, StageResult


@dataclass
class _TableQueue:
    lock: threading.Lock = field(default_factory=threading.Lock)
    waiting: list[tuple[str | None, DataFile, Future]] = field(default_factory=list)
    leader_active: bool = False


class GroupCommitter:
    def __init__(self, meta: MetaStore, max_group: int = 1000, max_bytes: int = 1 << 20):
        self.meta = meta
        self.max_group = max_group
        self.max_bytes = max_bytes  # of inline data in one transaction
        self._queues: dict[int, _TableQueue] = {}
        self._queues_lock = threading.Lock()
        self.groups = 0          # transactions committed
        self.items = 0           # appends committed through them

    def _queue(self, table_id: int) -> _TableQueue:
        with self._queues_lock:
            q = self._queues.get(table_id)
            if q is None:
                q = self._queues[table_id] = _TableQueue()
            return q

    def stage(self, table_id: int, key: str | None, f: DataFile) -> StageResult:
        """Stage one batch; blocks until the group it joined has committed."""
        q = self._queue(table_id)
        fut: Future = Future()
        with q.lock:
            q.waiting.append((key, f, fut))
            lead = not q.leader_active
            if lead:
                q.leader_active = True
        if lead:
            self._lead(table_id, q)
        return fut.result()

    def _group_size(self, waiting: list[tuple[str | None, DataFile, Future]]) -> int:
        size = 0
        for n, (_, f, _) in enumerate(waiting[:self.max_group]):
            size += len(f.inline or b"")
            if n and size > self.max_bytes:
                return n
        return min(len(waiting), self.max_group)

    def _lead(self, table_id: int, q: _TableQueue) -> None:
        while True:
            with q.lock:
                if not q.waiting:
                    q.leader_active = False
                    return
                n = self._group_size(q.waiting)
                group, q.waiting = q.waiting[:n], q.waiting[n:]
            try:
                results = self.meta.stage_append_many(table_id, [(k, f) for k, f, _ in group])
            except BaseException as e:  # noqa: BLE001 - every waiter in the group gets the error
                for _, _, fut in group:
                    fut.set_exception(e)
                continue
            self.groups += 1
            self.items += len(group)
            for (_, _, fut), res in zip(group, results):
                fut.set_result(res)
