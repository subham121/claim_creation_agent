"""Intake service: accept a request, queue it, and work the queue FIFO (docs/PIPELINE_DESIGN.md §1).

    submit(payload)    schema check (IntakeRequest), idempotent on transaction_id, enqueue as READY
    process_next()     claim the oldest READY request, run the pre-checks, hand the case to the orchestrator,
                       and set the final request status from the case outcome
    on_case_outcome()  after a CSR resumes a case (FNOL Express callback), update its request
"""
from __future__ import annotations

import logging
import socket
from datetime import timedelta
from typing import Any, Optional

from ..observability import bind, get_logger, observe_event
from . import prechecks
from .models import IntakeRequest, RequestRecord, RequestStatus, utcnow
from .queue import RequestQueue

log = get_logger("fnol_agent.intake")
MAX_ATTEMPTS = 3


def status_for(outcome) -> tuple[RequestStatus, str, str]:
    """Map a CaseOutcome to the request status, a code and a reason."""
    s = outcome.status
    claims = {c.claim_key: c.status for c in outcome.claims}
    if s == "WAITING_FOR_CSR":
        return RequestStatus.WAITING, "AWAITING_CSR", f"waiting for CSR: {claims}"
    if s.startswith("ROUTED_OUT") or s.startswith("MANUAL_REVIEW"):
        return RequestStatus.REJECTED, s, "not a claim the workflow processes"
    created = [k for k, v in claims.items() if v == "CLAIM_CREATED"]
    if created and len(created) == len(claims):
        return RequestStatus.CLAIM_CREATED, "CREATED", f"{len(created)} claim(s) created"
    if created:
        return RequestStatus.PARTIALLY_CREATED, "PARTIAL", f"created {created}; others {claims}"
    return RequestStatus.CLAIM_FAILED, "PARKED" if s == "PARKED" else "NOT_CREATED", f"no claim created: {claims}"


class IntakeService:
    def __init__(self, queue: RequestQueue, orchestrator, worker_id: Optional[str] = None, auditor=None):
        self.queue = queue
        self.orch = orchestrator
        self.auditor = auditor or getattr(orchestrator, "auditor", None)
        self.worker_id = worker_id or f"{socket.gethostname()}-{id(self) % 10000}"

    # ---- intake --------------------------------------------------------------
    def submit(self, payload: dict[str, Any] | IntakeRequest) -> tuple[RequestRecord, bool]:
        """Validate and enqueue. Returns (record, created). Re-sending a transaction id returns the stored
        record unchanged (idempotent); pydantic.ValidationError means the payload is invalid (HTTP 422)."""
        req = payload if isinstance(payload, IntakeRequest) else IntakeRequest.model_validate(payload)
        existing = self.queue.get(req.transaction_id)
        if existing is not None:
            return existing, False
        now = utcnow().isoformat()
        rec = RequestRecord(id=req.transaction_id, transaction_id=req.transaction_id, case_id=req.case_id,
                            request=req.model_dump(mode="json"), payload_hash=req.payload_hash(),
                            enqueued_at=now, available_at=now)
        rec.move(RequestStatus.READY, "accepted")
        try:
            self.queue.add(rec)
        except KeyError:                                  # lost a race with the same transaction id
            return self.queue.get(req.transaction_id), False
        with bind(transaction_id=rec.transaction_id, case_id=rec.case_id):
            self._event(rec, "READY", f"queued for case {rec.case_id}", payload=rec.request)
        return rec, True

    # ---- worker --------------------------------------------------------------
    def process_next(self) -> Optional[RequestRecord]:
        self.queue.requeue_expired()
        rec = self.queue.claim_next(self.worker_id)
        if rec is None:
            return None
        with bind(transaction_id=rec.transaction_id, case_id=rec.case_id):
            self._event(rec, "IN_PROGRESS", f"picked by {self.worker_id} (attempt {rec.attempts}, "
                                            f"waited {self._waited(rec)} s)", waited_s=self._waited(rec))
            decision = prechecks.run(rec, queue=self.queue, claims=self.orch.claims,
                                     load_docs=self.orch.source.load_case)
            if decision is not None:
                if decision.status is None:               # defer: put back with a delay
                    rec.deferrals += 1
                    rec.available_at = (utcnow() + timedelta(seconds=prechecks.DEFER_SECONDS)).isoformat()
                    rec.move(RequestStatus.READY, decision.reason, decision.code)
                else:
                    rec.duplicate_of = decision.duplicate_of
                    rec.move(decision.status, decision.reason, decision.code)
                self._event(rec, rec.status.value, f"pre-check {decision.code}: {decision.reason}",
                            reason_code=decision.code, duplicate_of=decision.duplicate_of,
                            status="ok" if decision.status is None else "rejected")
                return self.queue.save(rec)
            try:
                outcome = self.orch.run_case(rec.request.get("case_ref") or rec.case_id,  # logged + audited run
                                             transaction_id=rec.transaction_id,
                                             received_at=rec.request.get("submitted_at"))
            except Exception as e:                        # unexpected: retry a few times, then fail
                log.exception(f"REQUEST {rec.transaction_id} processing error")
                self._event(rec, "PROCESSING_ERROR", f"processing error on attempt {rec.attempts}: {e}",
                            status="error", reason_code="PROCESSING_ERROR")
                if rec.attempts < MAX_ATTEMPTS:
                    rec.move(RequestStatus.READY, f"processing error, will retry: {e}", "PROCESSING_ERROR")
                else:
                    rec.move(RequestStatus.CLAIM_FAILED, f"processing error after {rec.attempts} attempts: {e}",
                             "PROCESSING_ERROR")
                return self.queue.save(rec)
            return self._record_outcome(rec, outcome)

    def drain(self, limit: int = 100) -> list[RequestRecord]:
        done = []
        for _ in range(limit):
            rec = self.process_next()
            if rec is None:
                break
            done.append(rec)
        return done

    # ---- outcome -------------------------------------------------------------
    def _record_outcome(self, rec: RequestRecord, outcome) -> RequestRecord:
        status, code, reason = status_for(outcome)
        rec.run_id = outcome.run_id
        rec.result = {"case_status": outcome.status,
                      "claims": [{"claim_key": c.claim_key, "status": c.status, "claim_number": c.claim_number,
                                  "draft_id": c.draft_id, "verdict": c.verdict} for c in outcome.claims]}
        rec.lease_until = None
        rec.move(status, reason, code)
        self._event(rec, status.value, reason, reason_code=code, run_id=rec.run_id, result=rec.result)
        return self.queue.save(rec)

    # ---- visibility ----------------------------------------------------------
    @staticmethod
    def _waited(rec: RequestRecord) -> float:
        from datetime import datetime
        return round((utcnow() - datetime.fromisoformat(rec.enqueued_at)).total_seconds(), 1)

    def _event(self, rec: RequestRecord, name: str, message: str, status: str = "ok", **fields) -> None:
        """Request lifecycle: a log line and an audit event (type 'request', partition = case id)."""
        observe_event("request", name, f"REQUEST {rec.transaction_id} {name}: {message}",
                      level=logging.ERROR if status == "error" else logging.INFO, auditor=self.auditor,
                      status=status, case_id=rec.case_id, transaction_id=rec.transaction_id,
                      worker_id=self.worker_id, attempt=rec.attempts, **fields)

    def on_case_outcome(self, outcome) -> Optional[RequestRecord]:
        """A CSR resumed the case: update the request that is waiting on it."""
        waiting = [r for r in self.queue.by_case(outcome.case_id) if r.status == RequestStatus.WAITING]
        return self._record_outcome(waiting[-1], outcome) if waiting else None
