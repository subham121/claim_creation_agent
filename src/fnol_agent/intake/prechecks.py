"""Checks a worker runs when it picks a request up, before any agent works on it (docs/PIPELINE_DESIGN.md §1.4).

Each check returns None (go on) or a Decision. Order matters: cheapest and most certain first.

    STALE_REQUEST        submitted longer ago than REQUEST_MAX_AGE_HOURS        -> REJECTED
    DUPLICATE_CASE       another request for the same case is in progress,
                         waiting for a CSR, or already created its claims        -> DUPLICATE
    ALREADY_PROCESSED    the reconciled store shows every claim of the case
                         already created in Guidewire                            -> DUPLICATE
    NO_INPUT             neither reconciled JSONs nor extraction JSONs exist     -> REJECTED
    DOCUMENTS_PENDING    the request lists documents that are not there yet
                         (extraction still running)                              -> deferred, then REJECTED
    CASE_MISMATCH        the documents belong to another case id                 -> REJECTED
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any, Callable, Optional

from .. import config
from ..observability import log_step
from .models import ACTIVE_OR_DONE, RequestRecord, RequestStatus, utcnow

MAX_DEFERRALS = 5
DEFER_SECONDS = 60


@dataclass
class Decision:
    status: RequestStatus | None              # None = defer (stay READY, retry later)
    code: str
    reason: str
    duplicate_of: Optional[str] = None


@log_step(kind="check", name="precheck.stale")
def stale(rec: RequestRecord, **_) -> Optional[Decision]:
    submitted = datetime.fromisoformat(rec.request["submitted_at"])
    if utcnow() - submitted > timedelta(hours=config.REQUEST_MAX_AGE_HOURS):
        return Decision(RequestStatus.REJECTED, "STALE_REQUEST",
                        f"submitted {submitted.isoformat()}, older than {config.REQUEST_MAX_AGE_HOURS} h")
    return None


@log_step(kind="check", name="precheck.duplicate_case")
def duplicate_case(rec: RequestRecord, queue, **_) -> Optional[Decision]:
    for other in queue.by_case(rec.case_id):
        if other.transaction_id != rec.transaction_id and other.status in ACTIVE_OR_DONE:
            return Decision(RequestStatus.DUPLICATE, "DUPLICATE_CASE",
                            f"case {rec.case_id} is {other.status.value} under {other.transaction_id}",
                            duplicate_of=other.transaction_id)
    return None


@log_step(kind="check", name="precheck.already_processed")
def already_processed(rec: RequestRecord, claims, **_) -> Optional[Decision]:
    latest: dict[str, dict] = {}
    for r in claims.for_case(rec.case_id):
        if r["version"] >= latest.get(r["claim_key"], {}).get("version", 0):
            latest[r["claim_key"]] = r
    if latest and all(r.get("status") == "CLAIM_CREATED" for r in latest.values()):
        numbers = sorted(r.get("claim_number") or "?" for r in latest.values())
        return Decision(RequestStatus.DUPLICATE, "ALREADY_PROCESSED",
                        f"claims already created for case {rec.case_id}: {numbers}")
    return None


@log_step(kind="check", name="precheck.input_available")
def input_available(rec: RequestRecord, claims, load_docs, **_) -> Optional[Decision]:
    if claims.for_case(rec.case_id):
        return None                                        # reconciled JSON exists: documents not needed
    try:
        docs = load_docs(rec.request.get("case_ref") or rec.case_id)
    except (LookupError, OSError):
        docs = []
    if not docs:
        return Decision(RequestStatus.REJECTED, "NO_INPUT", f"no reconciled or extraction JSONs for {rec.case_id}")
    ids = {d.get("document_id") for d in docs}
    cases = {d.get("case_id") for d in docs}
    if cases - {rec.case_id}:
        return Decision(RequestStatus.REJECTED, "CASE_MISMATCH",
                        f"documents belong to {sorted(c for c in cases if c)}, request says {rec.case_id}")
    pending = sorted(set(rec.request.get("document_ids") or []) - ids)
    if pending:
        if rec.deferrals >= MAX_DEFERRALS:
            return Decision(RequestStatus.REJECTED, "DOCUMENTS_MISSING",
                            f"{len(pending)} expected documents never arrived: {pending}")
        return Decision(None, "DOCUMENTS_PENDING", f"waiting for {pending}")
    return None


CHECKS: list[Callable[..., Optional[Decision]]] = [stale, duplicate_case, already_processed, input_available]


def run(rec: RequestRecord, **ctx: Any) -> Optional[Decision]:
    for check in CHECKS:
        decision = check(rec, **ctx)
        if decision is not None:
            return decision
    return None
