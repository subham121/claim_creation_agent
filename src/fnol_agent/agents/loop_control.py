"""Circuit breaker for the validate -> enrich -> validate loop (docs/PIPELINE_DESIGN.md §8).

Asked by the orchestrator every time a claim comes back from validation with a failure. The loop may go on
only if every condition holds; the first one that fails is the stop reason written to the slot (and shown to
the CSR in FNOL Express):

    1. NOT_RETRYABLE      the verdict is a hard stop (invalid policy, duplicate, conflict, triage...)
    2. NO_ACTIONABLE_HINT no hint that an enrichment action can serve (e.g. driver name: no system has it)
    3. MAX_RETRIES        config.MAX_RETRIES (5) enrichment attempts already made
    4. NO_PROGRESS        the last enrichment changed nothing (STOP_ON_NO_PROGRESS)
    5. REPEATED_FAILURE   the same validation fingerprint (verdict + open hints) LOOP_REPEAT_LIMIT times in a row
    6. TIME_BUDGET        the loop has run longer than LOOP_MAX_SECONDS
    7. SYSTEM_UNAVAILABLE an API it depends on is down or its circuit breaker is open
"""
from __future__ import annotations

from typing import Optional

from .. import config
from ..observability import log_step
from ..models import RETRYABLE, Verdict
from ..state import ClaimSlot, now
from .enrichment import plan
from ..models import GoldenClaim, Hint


@log_step(kind="helper")
def stop_reason(slot: ClaimSlot) -> Optional[str]:
    """None = run another enrichment attempt; otherwise why the loop must end."""
    verdict = Verdict(slot["verdict"])
    loop = slot.get("loop") or {}
    iteration = loop.get("iteration", 0)
    attempts = slot.get("enrichment") or []
    if verdict == Verdict.SYSTEM_UNAVAILABLE:
        return "SYSTEM_UNAVAILABLE: a downstream API is down or its circuit breaker is open"
    if verdict not in RETRYABLE:
        return f"NOT_RETRYABLE: {verdict.value} cannot be fixed by enrichment"
    hints = [Hint.model_validate(h) for h in (slot.get("validation") or {}).get("hints", [])]
    actions, unresolved = plan(GoldenClaim.model_validate(slot["golden"]), hints)
    if not actions:
        return f"NO_ACTIONABLE_HINT: no enrichment source for {unresolved or slot.get('fields')}"
    if iteration >= config.MAX_RETRIES:
        return f"MAX_RETRIES: {config.MAX_RETRIES} enrichment attempts used, still {verdict.value}"
    if config.STOP_ON_NO_PROGRESS and attempts and not attempts[-1].get("changed"):
        return f"NO_PROGRESS: enrichment attempt {iteration} changed nothing"
    prints = loop.get("fingerprints") or []
    if len(prints) >= config.LOOP_REPEAT_LIMIT and len(set(prints[-config.LOOP_REPEAT_LIMIT:])) == 1:
        return f"REPEATED_FAILURE: same result {config.LOOP_REPEAT_LIMIT} times ({prints[-1]})"
    started = loop.get("started_at")
    if started is not None and now() - started > config.LOOP_MAX_SECONDS:
        return f"TIME_BUDGET: loop ran over {config.LOOP_MAX_SECONDS}s"
    return None
