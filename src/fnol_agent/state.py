"""The case state carried by the LangGraph graph from intake to the last agent (docs/PIPELINE_DESIGN.md §3).

One state per case (= one email = one intake request), checkpointed after every node under
thread_id = case_id. Agents read what they need and return only a patch; reducers merge the patches, so no
agent rebuilds or persists state itself:

    CaseState
    ├── request            who asked and when: transaction_id, case_id, case_ref, received_at, source
    ├── input_mode         "extracted" (per-document JSONs) | "reconciled" (golden JSONs from the store)
    ├── documents          validated extraction JSONs (only in extracted mode)
    ├── document_errors    documents rejected by the schema check
    ├── business_process   CLAIM | SUBMISSION | UNKNOWN | REJECTED
    ├── reconciled         True once every claim slot holds a golden JSON
    ├── claims             slot key (AUTO, GL, AUTO-2) -> ClaimSlot           reducer: merge per slot
    ├── active             slot the next agent works on (set by the orchestrator)
    ├── next               node the orchestrator routed to
    ├── status             RECEIVED ... COMPLETED | PARKED | ROUTED_OUT_* | MANUAL_REVIEW_*
    └── history            human-readable trail                               reducer: append

    ClaimSlot (one claim)
    ├── claim_key, lob, stage (RECONCILED / ENRICHED / CSR_RESUBMITTED), status (below)
    ├── golden             the reconciled JSON (GoldenClaim), versioned
    ├── validation         last ValidationResult: verdict, checks[], hints[], reasons
    ├── enrichment         list of EnrichmentAttempt (one per loop iteration)
    ├── loop               LoopState: iteration, started_at, fingerprints, stop_reason
    ├── claim              claim creation request / response (Kong -> Guidewire)
    ├── fnol_express       draft id, summary, priority
    └── verdict, reasons, retries, claim_number, draft_id   (flat copies for quick reads and the API)

Claim slot statuses:
    NEW / ENRICHED / RESUBMITTED -> needs validation
    VALIDATED                    -> passed validation; claim creation next
    VALIDATION_FAILED            -> enrichment or FNOL Express (orchestrator + loop guard decide)
    CLAIM_CREATED | AWAITING_CSR | CLOSED_BY_CSR | PARKED   -> settled or waiting
"""
from __future__ import annotations

import operator
import time
from typing import Annotated, Any, Optional, TypedDict

NEW, ENRICHED, RESUBMITTED = "NEW", "ENRICHED", "RESUBMITTED"
VALIDATED = "VALIDATED"
FAILED = "VALIDATION_FAILED"
CREATED, AWAITING, CLOSED = "CLAIM_CREATED", "AWAITING_CSR", "CLOSED_BY_CSR"
PARKED = "PARKED"
NEEDS_VALIDATION = (NEW, ENRICHED, RESUBMITTED)
SETTLED = (CREATED, CLOSED, PARKED)


def merge_claims(old: dict | None, new: dict | None) -> dict:
    """Reducer: agents update one claim slot at a time without clobbering siblings."""
    out = dict(old or {})
    for key, patch in (new or {}).items():
        out[key] = {**out.get(key, {}), **patch}
    return out


class RequestInfo(TypedDict, total=False):
    transaction_id: Optional[str]
    case_id: str
    case_ref: str
    received_at: Optional[str]
    source: Optional[str]


class LoopState(TypedDict, total=False):
    iteration: int                   # enrichment attempts so far (= retries)
    started_at: float                # epoch seconds when the loop began (survives a restart)
    fingerprints: list[str]          # validation fingerprint after each attempt
    stop_reason: Optional[str]       # why the circuit breaker ended the loop


class ClaimSlot(TypedDict, total=False):
    claim_key: str
    lob: str
    stage: str
    status: str
    golden: dict[str, Any]
    validation: dict[str, Any]
    enrichment: list[dict[str, Any]]
    loop: LoopState
    claim: dict[str, Any]
    fnol_express: dict[str, Any]
    verdict: Optional[str]
    reasons: list[str]
    fields: list[str]
    retries: int
    claim_number: Optional[str]
    draft_id: Optional[str]
    duplicate_of: Optional[str]


class CaseState(TypedDict, total=False):
    request: RequestInfo
    case_ref: str
    case_id: str
    input_mode: str
    documents: list[dict]
    document_errors: list[str]
    business_process: str
    reconciled: bool
    claims: Annotated[dict[str, ClaimSlot], merge_claims]
    active: Optional[str]
    next: str
    status: str
    history: Annotated[list[str], operator.add]


def new_slot(golden: dict[str, Any], claim_key: str, lob: str, stage: str = "RECONCILED") -> ClaimSlot:
    return ClaimSlot(claim_key=claim_key, lob=lob, golden=golden, status=NEW, stage=stage, retries=0,
                     enrichment=[], validation={}, loop=LoopState(iteration=0, fingerprints=[]))


def now() -> float:
    return time.time()
