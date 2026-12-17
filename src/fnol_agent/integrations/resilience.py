"""Circuit breaker per external API (docs/PIPELINE_DESIGN.md §8.3).

After BREAKER_FAILURE_THRESHOLD consecutive system failures an API's breaker opens: calls fail at once with
CircuitOpen (an UpstreamError, so agents report SYSTEM_UNAVAILABLE and the claim goes to FNOL Express or is
parked) instead of waiting on timeouts. After BREAKER_RESET_SECONDS one trial call is let through
(half-open); success closes the breaker, failure opens it again. Business answers (404, a rejected claim)
are not failures. The breakers live for the process, so they protect every case the worker handles.
"""
from __future__ import annotations

import functools
import logging
import threading
import time
from typing import Any

import httpx

from .. import config
from ..observability import observe_event
from .clients import IntegrationPending, UpstreamError


class CircuitOpen(UpstreamError):
    """The API failed repeatedly; calls are refused until the cool-down ends."""


class CircuitBreaker:
    def __init__(self, name: str):
        self.name = name
        self.failures = 0
        self.opened_at: float | None = None
        self._lock = threading.Lock()

    @property
    def state(self) -> str:
        if self.opened_at is None:
            return "closed"
        return "half_open" if time.monotonic() - self.opened_at >= config.BREAKER_RESET_SECONDS else "open"

    def _event(self, name: str, message: str, level: int = logging.WARNING) -> None:
        observe_event("circuit_breaker", name, f"CIRCUIT {self.name} {message}", level=level,
                      status="ok" if name == "closed" else "error", api=self.name, failures=self.failures)

    def before(self) -> None:
        state = self.state
        if state == "open":
            self._event("rejected", f"open: call refused ({self.failures} consecutive failures)")
            raise CircuitOpen(f"{self.name}: circuit open after {self.failures} consecutive failures")
        if state == "half_open":
            self._event("half_open", "half-open: letting one trial call through", logging.INFO)

    def success(self) -> None:
        with self._lock:
            was_open = self.opened_at is not None
            self.failures, self.opened_at = 0, None
        if was_open:
            self._event("closed", "closed: trial call succeeded", logging.INFO)

    def failure(self) -> None:
        with self._lock:
            self.failures += 1
            opening = self.failures >= config.BREAKER_FAILURE_THRESHOLD or self.opened_at is not None
            if opening:
                self.opened_at = time.monotonic()
        if opening:
            self._event("opened", f"opened after {self.failures} consecutive failures "
                                  f"(cool-down {config.BREAKER_RESET_SECONDS:g} s)")


class Breakers:
    """One breaker per API name, shared by every client wrapper in the process."""

    def __init__(self):
        self._all: dict[str, CircuitBreaker] = {}

    def get(self, name: str) -> CircuitBreaker:
        return self._all.setdefault(name, CircuitBreaker(name))

    def status(self) -> dict[str, dict[str, Any]]:
        return {n: {"state": b.state, "failures": b.failures} for n, b in self._all.items()}

    def wrap(self, obj: Any, name: str) -> Any:
        breaker = self.get(name)

        class _Guarded:
            def __getattr__(self, attr):
                target = getattr(obj, attr)
                if attr.startswith("_") or not callable(target):
                    return target

                @functools.wraps(target)
                def call(*args, **kwargs):
                    breaker.before()
                    try:
                        out = target(*args, **kwargs)
                    except IntegrationPending:
                        raise                       # not built yet: not a failure of a live system
                    except (UpstreamError, httpx.HTTPError):
                        breaker.failure()
                        raise
                    breaker.success()
                    return out
                return call

        return _Guarded()
