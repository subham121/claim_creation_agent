"""Request queue: FIFO by enqueue time, safe with several workers (docs/PIPELINE_DESIGN.md §1.3).

`claim_next` atomically moves the oldest READY request whose available_at has passed to IN_PROGRESS with a
lease. In Cosmos DB the move is an ETag-conditional replace, so two workers can never take the same request;
the loser simply tries the next one. A request whose lease expires (worker crashed) is put back by
`requeue_expired`.
"""
from __future__ import annotations

import threading
from datetime import timedelta
from typing import Optional, Protocol

from .. import config
from .models import RequestRecord, RequestStatus, utcnow


class RequestQueue(Protocol):
    def add(self, rec: RequestRecord) -> RequestRecord: ...
    def get(self, transaction_id: str) -> Optional[RequestRecord]: ...
    def save(self, rec: RequestRecord) -> RequestRecord: ...
    def claim_next(self, worker_id: str) -> Optional[RequestRecord]: ...
    def by_case(self, case_id: str) -> list[RequestRecord]: ...
    def list(self, status: Optional[RequestStatus] = None, limit: int = 100) -> list[RequestRecord]: ...
    def requeue_expired(self) -> int: ...


def lease(rec: RequestRecord, worker_id: str) -> RequestRecord:
    now = utcnow()
    rec.picked_at = now.isoformat()
    rec.lease_until = (now + timedelta(seconds=config.REQUEST_LEASE_SECONDS)).isoformat()
    rec.worker_id = worker_id
    rec.attempts += 1
    return rec.move(RequestStatus.IN_PROGRESS, f"picked by {worker_id}")


class InMemoryRequestQueue:
    def __init__(self):
        self._items: dict[str, RequestRecord] = {}
        self._lock = threading.Lock()

    def add(self, rec):
        with self._lock:
            if rec.transaction_id in self._items:
                raise KeyError(rec.transaction_id)
            self._items[rec.transaction_id] = rec
        return rec

    def get(self, transaction_id):
        return self._items.get(transaction_id)

    def save(self, rec):
        with self._lock:
            self._items[rec.transaction_id] = rec
        return rec

    def claim_next(self, worker_id):
        now = utcnow().isoformat()
        with self._lock:
            ready = sorted((r for r in self._items.values()
                            if r.status == RequestStatus.READY and r.available_at <= now),
                           key=lambda r: r.enqueued_at)
            return lease(ready[0], worker_id) if ready else None

    def by_case(self, case_id):
        return sorted((r for r in self._items.values() if r.case_id == case_id), key=lambda r: r.enqueued_at)

    def list(self, status=None, limit=100):
        rows = [r for r in self._items.values() if status is None or r.status == status]
        return sorted(rows, key=lambda r: r.enqueued_at)[:limit]

    def requeue_expired(self):
        now, n = utcnow().isoformat(), 0
        with self._lock:
            for r in self._items.values():
                if r.status == RequestStatus.IN_PROGRESS and r.lease_until and r.lease_until < now:
                    r.move(RequestStatus.READY, "lease expired; worker did not finish")
                    n += 1
        return n
