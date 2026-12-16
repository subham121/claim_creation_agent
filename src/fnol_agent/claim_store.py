"""Reconciled claim store: every version of the golden (reconciled) JSON, with its workflow status.

One record per claim version, kept for audit and for other systems (reporting, FNOL Express, replays):

    id            "{claim_key}-v{version}", e.g. "EM-1002-AUTO-v2"
    case_id       partition key (one email)
    claim_key     case_id-LOB
    version       1 = reconciled, +1 for each enrichment that changed data or CSR resubmission
    stage         RECONCILED | ENRICHED | CSR_RESUBMITTED
    status        NEW, ENRICHED, RESUBMITTED, VALIDATION_FAILED, CLAIM_CREATED, AWAITING_CSR, CLOSED_BY_CSR, PARKED
    verdict, reasons, claim_number, draft_id, retries, updated_at
    golden        the full reconciled JSON (fields, sources, confidences, conflicts, text findings)

A version's record is written when it is created and updated as its status changes, so the latest
version always shows where the claim stands. Writing is best effort: a store outage is logged and never
stops the workflow (the LangGraph checkpoint remains the source of truth for resuming).
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Optional, Protocol

log = logging.getLogger(__name__)

class ClaimStore(Protocol):
    def save(self, record: dict[str, Any]) -> None: ...
    def latest(self, claim_key: str) -> Optional[dict[str, Any]]: ...
    def for_case(self, case_id: str) -> list[dict[str, Any]]: ...


def build_record(slot: dict[str, Any]) -> dict[str, Any]:
    g = slot["golden"]
    return {
        "id": f"{slot['claim_key']}-v{g['version']}", "case_id": g["case_id"], "claim_key": slot["claim_key"],
        "lob": slot["lob"], "version": g["version"],
        "stage": slot.get("stage", "RECONCILED"),
        "status": slot.get("status"), "verdict": slot.get("verdict"), "reasons": slot.get("reasons", []),
        "claim_number": slot.get("claim_number"), "draft_id": slot.get("draft_id"),
        "retries": slot.get("retries", 0), "updated_at": datetime.now(timezone.utc).isoformat(),
        "golden": g,
    }


class InMemoryClaimStore:
    def __init__(self):
        self.items: dict[str, dict[str, Any]] = {}

    def save(self, record):
        self.items[record["id"]] = record

    def latest(self, claim_key):
        hits = [r for r in self.items.values() if r["claim_key"] == claim_key]
        return max(hits, key=lambda r: r["version"]) if hits else None

    def for_case(self, case_id):
        return sorted((r for r in self.items.values() if r["case_id"] == case_id),
                      key=lambda r: (r["claim_key"], r["version"]))


class NullClaimStore:
    def save(self, record):
        pass

    def latest(self, claim_key):
        return None

    def for_case(self, case_id):
        return []


class SafeClaimStore:
    """Wraps a store so a write failure is logged, not raised."""

    def __init__(self, inner: ClaimStore):
        self.inner = inner

    def record(self, slot: dict[str, Any]) -> None:
        try:
            self.inner.save(build_record(slot))
        except Exception as e:                                   # never block the claim on audit storage
            log.warning("could not store reconciled claim %s: %s", slot.get("claim_key"), e)

    def latest(self, claim_key):
        return self.inner.latest(claim_key)

    def for_case(self, case_id):
        return self.inner.for_case(case_id)
