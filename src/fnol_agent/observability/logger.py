"""Workflow logger: structured, correlated logs that show a graph run from start to end.

Generic (no FNOL knowledge), so any LangGraph workflow can use it:

    configure_logging()                                    # once at start-up (JSON lines or text)
    with run_context(run_id, case_id=..., entry="run_case"):
        graph.invoke(...)                                  # every log line carries run_id / case_id

    g.add_node("validation_agent", log_node("validation_agent", fn, kind="agent"))   # node start/end/state

    @log_step(kind="helper")                               # any tool or helper function
    def normalize_phone(...): ...

What it logs:

    * RUN START / RUN END      entry point, run id, total duration, the node path (receive > orchestrator > ...)
    * NODE START / NODE END    step number, node, duration, status (ok, error, interrupted)
    * STATE                    each state key the node changed, before -> after (nested: claims.AUTO.status)
    * ROUTE                    the next node a router chose, and why (from the node's output)
    * STEP START / STEP END    tools and helpers decorated with @log_step, nested under the current node

Every record gets the context fields run_id, case_id, claim_key, node and step, so one run can be
filtered out of App Service / Log Analytics logs with a single query on run_id.
"""
from __future__ import annotations

import contextvars
import functools
import json
import logging
import sys
import time
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Callable, Iterator, Optional

LOGGER_NAME = "workflow"

_ctx: contextvars.ContextVar[dict[str, Any]] = contextvars.ContextVar("workflow_log_ctx", default={})
_path: contextvars.ContextVar[Optional[list]] = contextvars.ContextVar("workflow_log_path", default=None)

CONTEXT_FIELDS = ("run_id", "transaction_id", "case_id", "claim_key", "node", "step")
INTERRUPT_NAMES = {"GraphInterrupt", "NodeInterrupt", "GraphBubbleUp"}   # LangGraph pause, not a failure


# ------------------------------------------------------------------ context
def current_context() -> dict[str, Any]:
    return dict(_ctx.get())


@contextmanager
def bind(**fields: Any) -> Iterator[dict[str, Any]]:
    """Add correlation fields (run_id, case_id, claim_key, node...) to every log line inside the block."""
    merged = {**_ctx.get(), **{k: v for k, v in fields.items() if v is not None}}
    token = _ctx.set(merged)
    try:
        yield merged
    finally:
        _ctx.reset(token)


def new_run_id() -> str:
    return uuid.uuid4().hex[:16]


def get_logger(name: str = LOGGER_NAME) -> logging.LoggerAdapter:
    return _ContextAdapter(logging.getLogger(name), {})


class _ContextAdapter(logging.LoggerAdapter):
    def process(self, msg, kwargs):
        extra = kwargs.setdefault("extra", {})
        extra.setdefault("ctx", current_context())
        return msg, kwargs


log = get_logger()


# ------------------------------------------------------------------ formatting
class JsonFormatter(logging.Formatter):
    """One JSON object per line: what Azure App Service log streaming and Log Analytics parse best."""

    def format(self, record: logging.LogRecord) -> str:
        out = {"ts": datetime.fromtimestamp(record.created, timezone.utc).isoformat(timespec="milliseconds"),
               "level": record.levelname, "logger": record.name, "msg": record.getMessage()}
        ctx = getattr(record, "ctx", None) or current_context()
        out.update({k: ctx[k] for k in CONTEXT_FIELDS if ctx.get(k) is not None})
        data = getattr(record, "data", None)
        if data:
            out["data"] = data
        if record.exc_info:
            out["exc"] = self.formatException(record.exc_info)
        return json.dumps(out, default=str)


class TextFormatter(logging.Formatter):
    """Readable form for a terminal: `12:00:01.123 INFO [run=ab12 case=EM-1002 node=validation_agent] msg`."""

    def format(self, record: logging.LogRecord) -> str:
        ctx = getattr(record, "ctx", None) or current_context()
        tags = " ".join(f"{k}={ctx[k]}" for k in ("run_id", "transaction_id", "case_id", "claim_key", "node")
                        if ctx.get(k))
        ts = datetime.fromtimestamp(record.created).strftime("%H:%M:%S.%f")[:-3]
        line = f"{ts} {record.levelname:<5} [{tags}] {record.getMessage()}"
        if record.exc_info:
            line += "\n" + self.formatException(record.exc_info)
        return line


def configure_logging(level: str = "INFO", fmt: str = "json", stream=None) -> None:
    """Install the formatter on the root logger (idempotent). fmt: json | text."""
    handler = logging.StreamHandler(stream or sys.stdout)
    handler.setFormatter(JsonFormatter() if fmt == "json" else TextFormatter())
    handler._workflow_handler = True                                  # type: ignore[attr-defined]
    root = logging.getLogger()
    root.handlers = [h for h in root.handlers if not getattr(h, "_workflow_handler", False)]
    root.addHandler(handler)
    root.setLevel(level.upper())


def _emit(level: int, msg: str, **data: Any) -> None:
    log.log(level, msg, extra={"data": {k: v for k, v in data.items() if v is not None} or None})


# ------------------------------------------------------------------ state changes
def diff_state(before: Any, patch: Any, prefix: str = "", limit: int = 40, max_depth: int = 3,
               appended: tuple[str, ...] = ("history",)) -> list[dict[str, Any]]:
    """Changes a node's output makes to the state: [{"path", "before", "after"}], e.g.
    claims.AUTO.status: NEW -> VALIDATION_FAILED. Below max_depth a changed dict is reported once, with
    the names of its changed keys (golden: changed fields, version). Keys in `appended` are append-only
    (reducer) lists and show as +n items. Values are shortened; at most `limit` changes are returned."""
    changes: list[dict[str, Any]] = []

    def walk(b: Any, p: Any, path: str, depth: int) -> None:
        if len(changes) >= limit:
            return
        if isinstance(p, dict) and isinstance(b, (dict, type(None))):
            b = b or {}
            if depth >= max_depth:
                keys = sorted(str(k) for k, v in p.items() if b.get(k) != v)
                if keys:
                    changes.append({"path": path, "before": "..." if b else None,
                                    "after": f"{'changed' if b else 'set'}: {', '.join(keys)}"})
                return
            for k, v in p.items():
                walk(b.get(k), v, f"{path}.{k}" if path else str(k), depth + 1)
        elif isinstance(p, list) and path.split(".")[-1] in appended:        # reducer appends: show growth
            changes.append({"path": path, "before": f"{len(b or [])} items", "after": f"+{len(p)} items"})
        elif b != p:
            changes.append({"path": path, "before": short(b), "after": short(p)})

    walk(before or {}, patch or {}, prefix, 0)
    if len(changes) >= limit:
        changes.append({"path": "...", "before": "", "after": f"more changes not shown (limit {limit})"})
    return changes


def short(v: Any, n: int = 120) -> Any:
    if isinstance(v, (int, float, bool)) or v is None:
        return v
    s = v if isinstance(v, str) else json.dumps(v, default=str)
    if len(s) <= n:
        return s
    if isinstance(v, (list, tuple)):
        return f"[{len(v)} items]"
    if isinstance(v, dict):
        return f"{{{len(v)} keys: {', '.join(list(map(str, v))[:8])}}}"
    return s[:n] + f"...(+{len(s) - n} chars)"


# ------------------------------------------------------------------ runs, nodes, steps
@contextmanager
def run_context(run_id: Optional[str] = None, *, entry: str = "invoke", **fields: Any) -> Iterator[str]:
    """One graph invocation. Logs RUN START / RUN END with the ordered node path and total duration."""
    run_id = run_id or new_run_id()
    path: list = []
    t0 = time.perf_counter()
    with bind(run_id=run_id, **fields):
        token = _path.set(path)
        _emit(logging.INFO, f"RUN START {entry}", entry=entry, **fields)
        status = "ok"
        try:
            yield run_id
        except BaseException as e:
            status = "interrupted" if type(e).__name__ in INTERRUPT_NAMES else "error"
            raise
        finally:
            ms = round((time.perf_counter() - t0) * 1000, 1)
            _emit(logging.INFO if status != "error" else logging.ERROR,
                  f"RUN END {entry} {status} in {ms} ms: " + " > ".join(n for n, _ in path),
                  entry=entry, status=status, duration_ms=ms, steps=len(path),
                  path=[{"node": n, "ms": m} for n, m in path])
            _path.reset(token)


def log_node(name: str, fn: Callable[[dict], dict], *, kind: str = "node",
             router_key: str = "next", reason_key: str = "history") -> Callable[[dict], dict]:
    """Wrap a LangGraph node: NODE START, the state it changed, the route it chose, NODE END."""

    @functools.wraps(fn)
    def run(state: dict) -> dict:
        path = _path.get()
        step = (len(path) + 1) if path is not None else None
        with bind(node=name, step=step):
            _emit(logging.INFO, f"NODE START #{step or '-'} {name}", kind=kind,
                  active=state.get("active") if isinstance(state, dict) else None)
            t0 = time.perf_counter()
            status, out = "ok", None
            try:
                out = fn(state)
                return out
            except BaseException as e:
                status = "interrupted" if type(e).__name__ in INTERRUPT_NAMES else "error"
                if status == "error":
                    log.exception(f"NODE ERROR {name}: {e}")
                raise
            finally:
                ms = round((time.perf_counter() - t0) * 1000, 1)
                if path is not None:
                    path.append((name, ms))
                if isinstance(out, dict):
                    for c in diff_state(state, {k: v for k, v in out.items() if k != router_key}):
                        _emit(logging.INFO, f"STATE {c['path']}: {c['before']} -> {c['after']}", **c)
                    if out.get(router_key):
                        why = (out.get(reason_key) or [""])[-1] if isinstance(out.get(reason_key), list) else ""
                        _emit(logging.INFO, f"ROUTE {name} -> {out[router_key]}" + (f" | {why}" if why else ""),
                              to=out[router_key], reason=why)
                _emit(logging.INFO if status != "error" else logging.ERROR,
                      f"NODE END #{step or '-'} {name} {status} in {ms} ms", kind=kind, status=status, duration_ms=ms)

    return run


def log_step(_fn: Optional[Callable] = None, *, kind: str = "helper", name: Optional[str] = None,
             log_args: bool = False, level: int = logging.DEBUG):
    """Decorator for tools and helper functions: STEP START / STEP END with duration and status.
    Helpers log at DEBUG by default (set FNOL_LOG_LEVEL=DEBUG to see them); tools pass level=INFO."""

    def deco(fn: Callable) -> Callable:
        label = name or fn.__qualname__

        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            if not log.isEnabledFor(level):
                return fn(*args, **kwargs)
            _emit(level, f"STEP START {kind} {label}", kind=kind,
                  args=short([*args, kwargs]) if log_args else None)
            t0 = time.perf_counter()
            try:
                result = fn(*args, **kwargs)
            except BaseException as e:
                _emit(logging.WARNING, f"STEP END {kind} {label} error in "
                      f"{round((time.perf_counter() - t0) * 1000, 1)} ms: {e}", kind=kind, status="error")
                raise
            _emit(level, f"STEP END {kind} {label} ok in {round((time.perf_counter() - t0) * 1000, 1)} ms",
                  kind=kind, status="ok")
            return result

        return wrapper

    return deco(_fn) if callable(_fn) else deco
