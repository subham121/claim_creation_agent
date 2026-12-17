"""Workflow auditor: a durable record of what every agent did, how long it took and what it cost.

Generic (no FNOL knowledge), so any LangGraph workflow can use it. One audit event is stored per unit of
work, all linked by run_id and a parent/child tree:

    run          one graph invocation (run_case, CSR resume...) with a summary of everything below it
    node         one agent / graph node: processing time, input state, output (state patch), status
    tool         one call to a client or tool object (policy.get, guidewire.create_claim...), any transport
    api_call     one HTTP request: method, URL, status code, latency, request and response, retry count
    llm_call     one model call: model, latency, prompt and output, input / output / total tokens, retries
    retry        a retry an operation made (attempt number and reason)

Usage:

    auditor = Auditor(sink=CosmosAuditSink(...))                # or InMemoryAuditSink(), NullAuditSink()
    with auditor.run(case_id="EM-1002", entry="run_case"):
        graph.invoke(...)
    g.add_node("validation_agent", auditor.node("validation_agent", fn))         # node spans
    clients.policy = auditor.instrument(clients.policy, "policy")               # tool spans
    auditor.instrument_httpx(http_client)                                       # api_call events
    model.invoke(..., config={"callbacks": [auditor.callback_handler()]})       # llm_call + tokens
    note_retry("guidewire.create_claim", attempt=2, reason="503")               # from any code

Events are buffered per run and written in one batch when the run ends (also when it pauses for a person),
together with the run summary: time per agent, token totals per model, API calls / errors / latency /
retries per endpoint. Writing is best effort: a sink failure is logged and never stops the workflow.

Payloads (state, prompts, request / response bodies) can hold personal data. They are stored only when
capture_payloads is on, with secret-looking keys and headers masked and each payload cut to max_chars.
"""
from __future__ import annotations

import contextvars
import functools
import json
import logging
import threading
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Iterator, Optional, Protocol

log = logging.getLogger(__name__)

INTERRUPT_NAMES = {"GraphInterrupt", "NodeInterrupt", "GraphBubbleUp"}     # LangGraph pause, not a failure
SECRET_KEYS = {"authorization", "api-key", "api_key", "apikey", "x-api-key", "ocp-apim-subscription-key",
               "cookie", "set-cookie", "password", "secret", "token", "access_token", "refresh_token",
               "client_secret", "connection_string"}


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


# ------------------------------------------------------------------ sinks
class AuditSink(Protocol):
    def write(self, events: list[dict[str, Any]]) -> None: ...
    def query(self, case_id: str, run_id: Optional[str] = None,
              types: Optional[list[str]] = None) -> list[dict[str, Any]]: ...


class InMemoryAuditSink:
    def __init__(self):
        self.events: list[dict[str, Any]] = []

    def write(self, events):
        self.events.extend(events)

    def query(self, case_id, run_id=None, types=None):
        return [e for e in self.events if e["case_id"] == case_id and (run_id is None or e["run_id"] == run_id)
                and (not types or e["type"] in types)]


class NullAuditSink:
    def write(self, events):
        pass

    def query(self, case_id, run_id=None, types=None):
        return []


# ------------------------------------------------------------------ payload policy
@dataclass
class PayloadPolicy:
    """What payload content is kept: off entirely, or masked and size-capped."""
    capture_payloads: bool = True
    max_chars: int = 20000
    secret_keys: set[str] = field(default_factory=lambda: set(SECRET_KEYS))

    def clean(self, value: Any) -> Any:
        if not self.capture_payloads or value is None:
            return None
        masked = self._mask(value)
        text = json.dumps(masked, default=str)
        if len(text) <= self.max_chars:
            return json.loads(text)
        return {"truncated": True, "chars": len(text), "preview": text[:self.max_chars]}

    def headers(self, headers: Any) -> dict[str, str]:
        return {k: ("***" if k.lower() in self.secret_keys else v) for k, v in dict(headers or {}).items()}

    def _mask(self, v: Any) -> Any:
        if isinstance(v, dict):
            return {k: ("***" if str(k).lower() in self.secret_keys else self._mask(x)) for k, x in v.items()}
        if isinstance(v, (list, tuple)):
            return [self._mask(x) for x in v]
        if hasattr(v, "model_dump"):
            return self._mask(v.model_dump(mode="json"))
        return v


# ------------------------------------------------------------------ spans
@dataclass
class Span:
    """An open unit of work. Set .output / .meta inside the block; children attach to it automatically."""
    type: str
    name: str
    run_id: Optional[str]
    case_id: Optional[str]
    parent_id: Optional[str]
    agent: Optional[str]
    claim_key: Optional[str] = None
    input: Any = None
    output: Any = None
    meta: dict[str, Any] = field(default_factory=dict)
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    started_at: str = field(default_factory=_now)
    t0: float = field(default_factory=time.perf_counter)
    retry_count: int = 0
    endpoint_calls: dict[str, int] = field(default_factory=dict)


@dataclass
class _Run:
    run_id: str
    case_id: str
    entry: str
    events: list[dict[str, Any]] = field(default_factory=list)
    lock: threading.Lock = field(default_factory=threading.Lock)
    seq: int = 0
    root: Optional[Span] = None


_run: contextvars.ContextVar[Optional[_Run]] = contextvars.ContextVar("audit_run", default=None)
_span: contextvars.ContextVar[Optional[Span]] = contextvars.ContextVar("audit_span", default=None)
_active: contextvars.ContextVar[Optional["Auditor"]] = contextvars.ContextVar("auditor", default=None)


def current_span() -> Optional[Span]:
    return _span.get()


def audit_event(kind: str, name: str, *, auditor: Optional["Auditor"] = None, status: str = "ok",
                **fields: Any) -> None:
    """Record a business event (a routing decision, a loop-guard stop, a breaker change, a request status) with
    the active auditor, or the one given. Outside a run it is written at once under fields['case_id']."""
    a = auditor or _active.get()
    if a is None:
        return
    try:
        if "payload" in fields:
            fields["payload"] = a.policy.clean(fields["payload"])
        a.record(kind, name, duration_ms=fields.pop("duration_ms", 0.0), status=status, **fields)
    except Exception as e:                                       # audit must never stop the workflow
        log.warning("audit event %s/%s not recorded: %s", kind, name, e)


def note_retry(operation: str, attempt: int, reason: str = "") -> None:
    """Record that `operation` is retrying (attempt >= 2). A no-op when no auditor is active."""
    a = _active.get()
    if a is not None:
        a.retry(operation, attempt, reason)


# ------------------------------------------------------------------ auditor
class Auditor:
    def __init__(self, sink: Optional[AuditSink] = None, policy: Optional[PayloadPolicy] = None,
                 ttl_seconds: Optional[int] = None):
        self.sink = sink or NullAuditSink()
        self.policy = policy or PayloadPolicy()
        self.ttl = ttl_seconds

    # ---- runs ------------------------------------------------------------------
    @contextmanager
    def run(self, case_id: str, entry: str = "invoke", run_id: Optional[str] = None,
            **meta: Any) -> Iterator[str]:
        """One graph invocation. Buffers its events and writes them, plus a summary, when it ends."""
        r = _Run(run_id or uuid.uuid4().hex[:16], case_id, entry)
        tokens = (_run.set(r), _active.set(self))
        root = Span("run", entry, r.run_id, case_id, None, None, meta=dict(meta))
        r.root = root
        span_token = _span.set(root)
        status, error = "ok", None
        try:
            yield r.run_id
        except BaseException as e:
            status, error = _status_of(e), (None if _status_of(e) == "interrupted" else repr(e))
            raise
        finally:
            _span.reset(span_token)
            root.meta["summary"] = summarize(r.events)
            self._close(root, status, error, r)
            _active.reset(tokens[1])
            _run.reset(tokens[0])
            self.flush(r)

    @staticmethod
    def annotate_run(**meta: Any) -> None:
        """Add fields (final status, outcome...) to the current run's audit record."""
        r = _run.get()
        if r is not None and r.root is not None:
            r.root.meta.update(meta)

    def flush(self, r: _Run) -> None:
        with r.lock:
            batch, r.events = r.events, []
        if not batch:
            return
        try:
            self.sink.write(batch)
        except Exception as e:                                  # audit must never stop the workflow
            log.warning("audit write failed for run %s (%d events): %s", r.run_id, len(batch), e)

    # ---- spans -----------------------------------------------------------------
    @contextmanager
    def span(self, kind: str, name: str, input: Any = None, claim_key: Optional[str] = None,
             **meta: Any) -> Iterator[Span]:
        parent = _span.get()
        r = _run.get()
        agent = name if kind == "node" else (parent.agent if parent else None)
        s = Span(kind, name, r.run_id if r else None, r.case_id if r else None, parent.id if parent else None,
                 agent, claim_key or (parent.claim_key if parent else None),
                 input=self.policy.clean(input), meta=dict(meta))
        token = _span.set(s)
        status, error = "ok", None
        try:
            yield s
        except BaseException as e:
            status = _status_of(e)
            error = None if status == "interrupted" else f"{e.__class__.__name__}: {e}"
            raise
        finally:
            _span.reset(token)
            self._close(s, status, error)

    def _close(self, s: Span, status: str, error: Optional[str], r: Optional[_Run] = None) -> None:
        ev = {"id": s.id, "type": s.type, "name": s.name, "run_id": s.run_id, "case_id": s.case_id,
              "parent_id": s.parent_id, "agent": s.agent, "claim_key": s.claim_key,
              "started_at": s.started_at, "ended_at": _now(),
              "duration_ms": round((time.perf_counter() - s.t0) * 1000, 2), "status": status, "error": error,
              "retry_count": s.retry_count, "input": s.input,
              "output": self.policy.clean(s.output), **{k: v for k, v in s.meta.items() if v is not None}}
        self._add(ev, r)

    def record(self, kind: str, name: str, *, duration_ms: float, status: str = "ok",
               error: Optional[str] = None, **fields: Any) -> dict[str, Any]:
        """Record a finished event (an HTTP call or model call measured elsewhere) under the current span."""
        parent, r = _span.get(), _run.get()
        ev = {"id": uuid.uuid4().hex, "type": kind, "name": name, "run_id": r.run_id if r else None,
              "case_id": r.case_id if r else None, "parent_id": parent.id if parent else None,
              "agent": parent.agent if parent else None, "claim_key": parent.claim_key if parent else None,
              "started_at": fields.pop("started_at", None) or _now(), "ended_at": _now(),
              "duration_ms": round(duration_ms, 2), "status": status, "error": error,
              **{k: v for k, v in fields.items() if v is not None}}
        self._add(ev)
        return ev

    def _add(self, ev: dict[str, Any], r: Optional[_Run] = None) -> None:
        r = r or _run.get()
        if self.ttl:
            ev["ttl"] = self.ttl
        if r is None:                                           # outside a run: write straight away
            ev["case_id"] = ev.get("case_id") or "unscoped"
            try:
                self.sink.write([ev])
            except Exception as e:
                log.warning("audit write failed: %s", e)
            return
        with r.lock:
            r.seq += 1
            ev["seq"] = r.seq
            r.events.append(ev)

    def retry(self, operation: str, attempt: int, reason: str = "") -> None:
        s = _span.get()
        if s is not None:
            s.retry_count += 1
        self.record("retry", operation, duration_ms=0, status="retry", attempt=attempt, reason=reason)

    # ---- graph nodes -----------------------------------------------------------
    def node(self, name: str, fn: Callable[[dict], dict],
             input_view: Optional[Callable[[dict], Any]] = None,
             claim_key_of: Optional[Callable[[dict], Optional[str]]] = None) -> Callable[[dict], dict]:
        """Wrap a LangGraph node: its processing time, input (input_view(state) or the whole state),
        output (the state patch it returned) and status. LLM, tool and API events inside attach to it."""

        @functools.wraps(fn)
        def run(state: dict) -> dict:
            view = input_view(state) if input_view else state
            key = claim_key_of(state) if claim_key_of else None
            with self.span("node", name, input=view, claim_key=key) as s:
                out = fn(state)
                s.output = out
                return out

        return run

    # ---- tools / clients ---------------------------------------------------------
    def instrument(self, obj: Any, name: str, kind: str = "tool") -> Any:
        """Proxy whose public methods each run in a `tool` span (args in, result out, errors, latency)."""
        auditor = self

        class _Audited:
            def __getattr__(self, attr):
                target = getattr(obj, attr)
                if attr.startswith("_") or not callable(target):
                    return target

                @functools.wraps(target)
                def call(*args, **kwargs):
                    with auditor.span(kind, f"{name}.{attr}",
                                      input={"args": list(args), "kwargs": kwargs} if args or kwargs else None) as s:
                        result = target(*args, **kwargs)
                        s.output = result
                        return result
                return call

            def __repr__(self):
                return f"Audited({obj!r})"

        return _Audited()

    def instrument_httpx(self, client: Any) -> Any:
        """Attach request/response hooks to an httpx.Client (TestClient included): one api_call per request
        with method, URL, status, latency, masked headers, request / response bodies and the retry count
        (earlier calls to the same endpoint within the same parent span)."""
        policy = self.policy

        def on_request(request):
            request.extensions["audit_t0"] = time.perf_counter()
            request.extensions["audit_started"] = _now()

        def on_response(response):
            req = response.request
            ms = (time.perf_counter() - req.extensions.get("audit_t0", time.perf_counter())) * 1000
            response.read()
            endpoint = f"{req.method} {req.url.path}"
            parent = _span.get()
            prior = 0
            if parent is not None:
                prior = parent.endpoint_calls.get(endpoint, 0)
                parent.endpoint_calls[endpoint] = prior + 1
                if prior:
                    parent.retry_count += 1
            ok = response.status_code < 400 or response.status_code == 404
            self.record("api_call", endpoint, duration_ms=ms, started_at=req.extensions.get("audit_started"),
                        status="ok" if ok else "error",
                        error=None if ok else f"HTTP {response.status_code}",
                        retry_count=prior,
                        http={"method": req.method, "url": str(req.url), "status_code": response.status_code,
                              "request_headers": policy.headers(req.headers) if policy.capture_payloads else None,
                              "request_body": policy.clean(_body(req.content)),
                              "response_body": policy.clean(_body(response.content))})

        hooks = client.event_hooks
        hooks.setdefault("request", []).append(on_request)
        hooks.setdefault("response", []).append(on_response)
        client.event_hooks = hooks
        return client

    # ---- LLM -------------------------------------------------------------------
    def callback_handler(self):
        """LangChain callback handler: one llm_call per model call with tokens, latency, prompt and output."""
        return _LlmAuditHandler(self)


def _status_of(e: BaseException) -> str:
    return "interrupted" if type(e).__name__ in INTERRUPT_NAMES else "error"


def _body(raw: bytes | None) -> Any:
    if not raw:
        return None
    try:
        return json.loads(raw)
    except Exception:
        return raw[:2000].decode("utf-8", "replace")


# ------------------------------------------------------------------ LangChain handler
try:
    from langchain_core.callbacks import BaseCallbackHandler
except Exception:                                               # langchain not installed: LLM auditing off
    BaseCallbackHandler = object                                # type: ignore[misc,assignment]


class _LlmAuditHandler(BaseCallbackHandler):                     # type: ignore[misc,valid-type]
    raise_error = False

    def __init__(self, auditor: Auditor):
        self.auditor = auditor
        self._open: dict[Any, dict[str, Any]] = {}

    def _start(self, run_id, serialized, prompt, kwargs):
        params = kwargs.get("invocation_params") or {}
        model = (params.get("model") or params.get("model_name") or params.get("azure_deployment")
                 or (kwargs.get("metadata") or {}).get("ls_model_name")
                 or ((serialized or {}).get("kwargs") or {}).get("model") or "unknown")
        # the parent span and run are captured now: callbacks may finish on another thread
        self._open[run_id] = {"t0": time.perf_counter(), "started_at": _now(), "model": model, "prompt": prompt,
                              "span": _span.get(), "run": _run.get(), "name": kwargs.get("name"), "retries": 0}

    def on_chat_model_start(self, serialized, messages, *, run_id, **kwargs):
        prompt = [[{"role": getattr(m, "type", "?"), "content": getattr(m, "content", m)} for m in batch]
                  for batch in messages]
        self._start(run_id, serialized, prompt, kwargs)

    def on_llm_start(self, serialized, prompts, *, run_id, **kwargs):
        self._start(run_id, serialized, prompts, kwargs)

    def on_retry(self, retry_state, *, run_id, **kwargs):
        if run_id in self._open:
            self._open[run_id]["retries"] += 1

    def on_llm_end(self, response, *, run_id, **kwargs):
        self._finish(run_id, response, None)

    def on_llm_error(self, error, *, run_id, **kwargs):
        self._finish(run_id, None, error)

    def _finish(self, run_id, response, error):
        st = self._open.pop(run_id, None)
        if st is None:
            return
        usage, output = _usage_and_output(response) if response is not None else ({}, None)
        span_token = _span.set(st["span"])
        run_token = _run.set(st["run"])
        try:
            p = self.auditor.policy
            self.auditor.record(
                "llm_call", st["name"] or st["model"], duration_ms=(time.perf_counter() - st["t0"]) * 1000,
                started_at=st["started_at"], status="error" if error else "ok",
                error=f"{type(error).__name__}: {error}" if error else None, retry_count=st["retries"],
                model=st["model"], tokens=usage or None,
                input=p.clean(st["prompt"]), output=p.clean(output))
        finally:
            _run.reset(run_token)
            _span.reset(span_token)


def _usage_and_output(response) -> tuple[dict[str, int], Any]:
    usage: dict[str, int] = {}
    output = None
    gens = getattr(response, "generations", None) or []
    if gens and gens[0]:
        g = gens[0][0]
        msg = getattr(g, "message", None)
        um = getattr(msg, "usage_metadata", None) if msg is not None else None
        if um:
            usage = {"input": um.get("input_tokens", 0), "output": um.get("output_tokens", 0),
                     "total": um.get("total_tokens", 0)}
            details = um.get("output_token_details") or {}
            if details.get("reasoning"):
                usage["reasoning"] = details["reasoning"]
        if msg is not None:
            output = msg.content or getattr(msg, "tool_calls", None) or getattr(msg, "additional_kwargs", None)
        else:
            output = getattr(g, "text", None)
    if not usage:
        tu = (getattr(response, "llm_output", None) or {}).get("token_usage") or {}
        if tu:
            usage = {"input": tu.get("prompt_tokens", 0), "output": tu.get("completion_tokens", 0),
                     "total": tu.get("total_tokens", 0)}
    return usage, output


# ------------------------------------------------------------------ run summary
def summarize(events: list[dict[str, Any]]) -> dict[str, Any]:
    """Roll a run's events up: time per agent, tokens per model, API calls / errors / latency / retries."""
    agents: dict[str, dict[str, Any]] = {}
    models: dict[str, dict[str, Any]] = {}
    endpoints: dict[str, dict[str, Any]] = {}
    tools: dict[str, dict[str, Any]] = {}
    retries = 0
    decisions: list[str] = []
    loop: dict[str, list[dict[str, Any]]] = {}
    breaker_events: list[dict[str, Any]] = []
    for e in events:
        t = e["type"]
        if t == "node":
            a = agents.setdefault(e["name"], {"runs": 0, "total_ms": 0.0, "errors": 0, "interrupted": 0})
            a["runs"] += 1
            a["total_ms"] = round(a["total_ms"] + e["duration_ms"], 2)
            a["errors"] += e["status"] == "error"
            a["interrupted"] += e["status"] == "interrupted"
        elif t == "llm_call":
            m = models.setdefault(e.get("model", "unknown"), {"calls": 0, "errors": 0, "total_ms": 0.0,
                                                               "input_tokens": 0, "output_tokens": 0,
                                                               "total_tokens": 0})
            tok = e.get("tokens") or {}
            m["calls"] += 1
            m["errors"] += e["status"] == "error"
            m["total_ms"] = round(m["total_ms"] + e["duration_ms"], 2)
            m["input_tokens"] += tok.get("input", 0)
            m["output_tokens"] += tok.get("output", 0)
            m["total_tokens"] += tok.get("total", 0)
        elif t == "api_call":
            x = endpoints.setdefault(e["name"], {"calls": 0, "errors": 0, "total_ms": 0.0, "max_ms": 0.0,
                                                 "retries": 0})
            x["calls"] += 1
            x["errors"] += e["status"] == "error"
            x["total_ms"] = round(x["total_ms"] + e["duration_ms"], 2)
            x["max_ms"] = max(x["max_ms"], e["duration_ms"])
            x["retries"] += 1 if e.get("retry_count") else 0
        elif t == "tool":
            x = tools.setdefault(e["name"], {"calls": 0, "errors": 0, "total_ms": 0.0})
            x["calls"] += 1
            x["errors"] += e["status"] == "error"
            x["total_ms"] = round(x["total_ms"] + e["duration_ms"], 2)
        elif t == "retry":
            retries += 1
        elif t == "decision":
            decisions.append(f"{e['name']}" + (f" [{e['claim_key']}]" if e.get("claim_key") else ""))
        elif t == "loop_guard":
            loop.setdefault(e.get("claim_key") or "?", []).append(
                {"iteration": e.get("iteration"), "decision": e["name"], "reason": e.get("reason")})
        elif t == "circuit_breaker":
            breaker_events.append({"api": e.get("api"), "event": e["name"], "failures": e.get("failures")})
    tokens = {k: sum(m[k] for m in models.values()) for k in ("input_tokens", "output_tokens", "total_tokens")}
    return {"agents": agents, "llm": {"by_model": models, **tokens}, "api": endpoints, "tools": tools,
            "retries": {"noted": retries, "repeated_api_calls": sum(x["retries"] for x in endpoints.values())},
            "path": [e["name"] for e in events if e["type"] == "node"],
            "decisions": decisions, "loop": loop, "circuit_breakers": breaker_events}
