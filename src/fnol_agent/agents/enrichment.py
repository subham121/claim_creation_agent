"""Enrichment agent (WBS 6.x). Design: docs/PIPELINE_DESIGN.md §7.

Driven by the hints the validation agent left in the state, in three steps:

  1. plan     each retryable hint -> an enrichment action (config.HINT_ACTIONS) that `provides` the field and
              whose request `inputs` are available in the golden claim. Hints no action can serve are
              reported as unresolved (the orchestrator's circuit breaker stops the loop on those).
  2. call     one request per action (several hints served by the same API = one call), built from the
              golden fields the action needs; the response is parsed and mapped to golden fields.
  3. apply    with provenance (source=ENRICHMENT, confidence 1.0, evidence URI of the system of record):
                missing field              -> filled
                low-confidence / email-only -> confirmed when the system agrees (confidence -> 1.0)
                invalid format              -> replaced, the document value kept as a candidate
                system disagrees with docs  -> a conflict for the CSR; documents are never overwritten

Every call and its effect is recorded as an EnrichmentAttempt in the claim slot, so the next validation,
the loop guard, FNOL Express and the audit trail can all see what was tried.
"""
from __future__ import annotations

from types import SimpleNamespace
from typing import Any

from .. import config
from ..models import Candidate, Conflict, EnrichmentAttempt, EnrichmentCall, GoldenClaim, GoldenField, Hint
from ..normalize import comparable, normalize
from ..observability import log_step


@log_step(kind="helper")
def plan(g: GoldenClaim, hints: list[Hint]) -> tuple[dict[str, list[Hint]], list[str]]:
    """Group the hints by the action that will serve them. Returns ({action: hints}, unresolved fields)."""
    by_action: dict[str, list[Hint]] = {}
    unresolved: list[str] = []
    for h in hints:
        if not h.retryable:
            unresolved.append(h.field)
            continue
        for name in config.HINT_ACTIONS.get(h.code, []):
            action = config.ENRICHMENT_ACTIONS.get(name, {})
            if h.field in action.get("provides", {}) and all(g.value(i) not in (None, "") for i in action["inputs"]):
                by_action.setdefault(name, []).append(h)
                break
        else:
            unresolved.append(h.field)
    return by_action, sorted(set(unresolved))


def _call(action: dict[str, Any], clients: Any, request: dict[str, Any]) -> dict | None:
    client = getattr(clients, action["client"])
    method = getattr(client, action.get("method", "lookup"))
    return method(*[request[i] for i in action["inputs"]])


def _apply(g: GoldenClaim, h: Hint, value: Any, evidence: str, call: EnrichmentCall) -> bool:
    field = h.field
    cand = Candidate(value=normalize(field, value), source="ENRICHMENT", confidence=1.0, evidence_uri=evidence)
    existing = g.fields.get(field)
    if existing is None or existing.value in (None, ""):
        g.fields[field] = GoldenField(value=cand.value, confidence=1.0, status="enriched", chosen_by="enrichment",
                                      candidates=[*(existing.candidates if existing else []), cand])
        call.filled.append(field)
        return True
    if comparable(field, existing.value) == comparable(field, value):
        if "ENRICHMENT" in existing.sources and existing.confidence >= 1.0:
            return False                                  # already confirmed earlier: no new information
        existing.candidates.append(cand)
        existing.confidence, existing.chosen_by = 1.0, "confirmed_by_system"
        call.confirmed.append(field)
        return True
    if h.code == "INVALID_FORMAT":
        g.fields[field] = GoldenField(value=cand.value, confidence=1.0, status="enriched",
                                      chosen_by="enrichment:replaced_invalid", candidates=[*existing.candidates, cand])
        call.filled.append(field)
        return True
    if field not in {c.field for c in g.conflicts}:
        g.conflicts.append(Conflict(field=field, candidates=[*existing.candidates, cand],
                                    note=f"documents say {existing.value!r}, system says {value!r}"))
        call.conflicts.append(field)
        return True
    return False


def run(g: GoldenClaim, hints: list[Hint], clients: Any, iteration: int = 1) -> tuple[GoldenClaim, EnrichmentAttempt, list[str]]:
    """One enrichment turn. Returns (new golden, attempt record, notes). API errors propagate (UpstreamError)."""
    g = g.model_copy(deep=True)
    by_action, unresolved = plan(g, hints)
    attempt = EnrichmentAttempt(iteration=iteration, hints=hints, unresolved=unresolved)
    notes = [f"{f}: no system of record can supply it" for f in unresolved]
    for name, hs in by_action.items():
        action = config.ENRICHMENT_ACTIONS[name]
        request = {i: g.value(i) for i in action["inputs"]}
        call = EnrichmentCall(action=name, request=request)
        attempt.calls.append(call)
        record = _call(action, clients, request)
        if not record:
            call.status = "NOT_FOUND"
            notes.append(f"{name}: no record for {request}")
            continue
        evidence = f"{name}://" + "/".join(str(v) for v in request.values())
        for h in hs:
            value = record.get(action["provides"][h.field])
            if value in (None, ""):
                notes.append(f"{h.field}: not in {name} response")
                continue
            attempt.changed |= _apply(g, h, value, evidence, call)
        notes.append(f"{name}: filled {call.filled or '-'}, confirmed {call.confirmed or '-'}"
                     + (f", conflicts {call.conflicts}" if call.conflicts else ""))
    if attempt.changed:
        g.version += 1
    return g, attempt, notes or ["nothing to enrich"]


@log_step(kind="tool")
def enrich(g: GoldenClaim, fields: list[str], customer: Any) -> tuple[GoldenClaim, bool, list[str]]:
    """Field-list form (kept for callers that have no hints): treat each field as missing or low-confidence."""
    hints = [Hint(code="MISSING_FIELD" if g.value(f) in (None, "") else "LOW_CONFIDENCE", field=f,
                  retryable=f in config.ENRICHABLE_FIELDS) for f in fields]
    g2, attempt, notes = run(g, hints, SimpleNamespace(customer=customer))
    return g2, attempt.changed, notes
