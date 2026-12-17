"""Visibility helpers for agentic workflows: `logger` (how the graph ran) and `audit` (what each agent did,
how long it took, what it cost). Both are generic; `observe_node` applies the two to one graph node."""
from __future__ import annotations

from typing import Any, Callable, Optional

import logging

from .audit import (Auditor, AuditSink, InMemoryAuditSink, NullAuditSink, PayloadPolicy, audit_event, note_retry,
                    summarize)
from .logger import bind, configure_logging, current_context, get_logger, log_node, log_step, new_run_id, run_context

__all__ = ["Auditor", "AuditSink", "InMemoryAuditSink", "NullAuditSink", "PayloadPolicy", "note_retry",
           "summarize", "bind", "configure_logging", "get_logger", "log_node", "log_step", "new_run_id",
           "run_context", "observe_node", "observe_event", "audit_event", "current_context"]


def observe_event(kind: str, name: str, message: str, *, level: int = logging.INFO, auditor: Optional[Auditor] = None,
                  status: str = "ok", **fields: Any) -> None:
    """One business event, seen in both places: a log line (with the run / transaction / case context) and an
    audit event of type `kind` (decision, loop_guard, circuit_breaker, request...). Fields go to both."""
    get_logger().log(level, message, extra={"data": {k: v for k, v in fields.items() if k != "payload"}})
    audit_event(kind, name, auditor=auditor, status=status, **fields)


def observe_node(name: str, fn: Callable[[dict], dict], auditor: Optional[Auditor] = None, *, kind: str = "node",
                 input_view: Optional[Callable[[dict], Any]] = None,
                 claim_key_of: Optional[Callable[[dict], Optional[str]]] = None) -> Callable[[dict], dict]:
    """Log and audit one LangGraph node (logging outside, so the log shows the audited duration too)."""
    inner = auditor.node(name, fn, input_view, claim_key_of) if auditor else fn
    return log_node(name, inner, kind=kind)
