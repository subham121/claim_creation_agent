"""Orchestration agent as a LangGraph supervisor (hub-and-spoke).

Every request lands on the orchestrator. Every agent reports back to the orchestrator.
Only the orchestrator decides what runs next:

    receive ─► ORCHESTRATOR ◄──────────────────────────────────────────────┐
                 │  not reconciled            ─► reconciliation_agent ──────┤
                 │  reconciled, not validated ─► validation_agent ──────────┤  (on PASS it calls the
                 │  validation failed, retryable, retries < 3                │   middleware -> Guidewire)
                 │                            ─► enrichment_agent ──────────┤
                 │  failed, not retryable / 3 retries used / no progress     │
                 │                            ─► fnol_express_agent ────────┤
                 │  waiting on a CSR          ─► wait_for_csr (interrupt) ──┘
                 │  submission                ─► route_out ─► END
                 └  all claims settled        ─► finish ─► END

One email can hold several LOBs; each is a "claim slot" the orchestrator drives independently.
"""
from __future__ import annotations

import operator
from typing import Annotated, Any, Optional, TypedDict

from langgraph.graph import END, START, StateGraph
from langgraph.types import interrupt

from .. import config
from ..agents import enrichment, reconciliation, validation
from ..ingest import InputSource, assemble_case, validate_documents
from ..integrations.clients import Clients
from ..llm import TieBreaker
from ..models import RETRYABLE, Candidate, ExtractionDocument, GoldenClaim, GoldenField, Verdict

# claim-slot statuses
NEW, ENRICHED, RESUBMITTED = "NEW", "ENRICHED", "RESUBMITTED"            # -> needs validation
FAILED = "VALIDATION_FAILED"                                             # -> enrich or FNOL Express
CREATED, AWAITING, CLOSED = "CLAIM_CREATED", "AWAITING_CSR", "CLOSED_BY_CSR"   # settled / parked


def merge_claims(old: dict | None, new: dict | None) -> dict:
    """Reducer: agents update one claim slot at a time without clobbering siblings."""
    out = dict(old or {})
    for lob, patch in (new or {}).items():
        out[lob] = {**out.get(lob, {}), **patch}
    return out


class CaseState(TypedDict, total=False):
    case_ref: str
    case_id: str
    documents: list[dict]
    business_process: str
    reconciled: bool
    claims: Annotated[dict[str, dict], merge_claims]     # LOB -> claim slot
    active: Optional[str]                                 # LOB the next agent works on
    next: str
    status: str
    history: Annotated[list[str], operator.add]


def build_orchestration_graph(source: InputSource, clients: Clients, checkpointer=None,
                              tie_breaker: TieBreaker | None = None):

    # ------------------------------------------------------------------ receive
    def receive(state: CaseState) -> CaseState:
        if state.get("reconciled"):            # request already carries a reconciled golden JSON
            return {"status": "RECEIVED", "business_process": "CLAIM",
                    "history": ["receive: reconciled JSON received"]}
        good, errors = validate_documents(source.load_case(state["case_ref"]))
        case_id, docs, notes = assemble_case(good)
        bp, bp_notes = reconciliation.decide_business_process(docs)
        return {"case_id": case_id, "documents": [d.model_dump(by_alias=True) for d in docs],
                "business_process": bp, "reconciled": False, "claims": {}, "status": "RECEIVED",
                "history": [f"receive: {len(docs)} extraction JSONs, {len(errors)} rejected {errors or ''}".strip(),
                            *notes, *bp_notes]}

    # ------------------------------------------------------------------ the hub
    def orchestrator(state: CaseState) -> CaseState:
        def go(nxt: str, why: str, lob: Optional[str] = None) -> CaseState:
            label = f" [{lob}]" if lob else ""
            return {"next": nxt, "active": lob, "history": [f"ORCHESTRATOR -> {nxt}{label}: {why}"]}

        if state.get("business_process") != "CLAIM":
            return go("route_out", f"business process is {state.get('business_process')}")
        if not state.get("reconciled"):
            return go("reconciliation_agent", f"{len(state.get('documents', []))} JSONs not yet reconciled")

        for lob, slot in sorted(state.get("claims", {}).items()):
            st = slot["status"]
            if st in (NEW, ENRICHED, RESUBMITTED):
                return go("validation_agent", f"reconciled JSON v{slot['golden']['version']} ready ({st})", lob)
            if st == FAILED:
                verdict = Verdict(slot["verdict"])
                retries = slot.get("retries", 0)
                if verdict not in RETRYABLE:
                    return go("fnol_express_agent", f"{verdict.value} is not fixable by enrichment", lob)
                if slot.get("stalled"):
                    return go("fnol_express_agent", f"enrichment made no progress after {retries} retries", lob)
                if retries >= config.MAX_RETRIES:
                    return go("fnol_express_agent", f"{config.MAX_RETRIES} retries used, still {verdict.value}", lob)
                return go("enrichment_agent",
                          f"{verdict.value} {slot.get('fields')}, retry {retries + 1}/{config.MAX_RETRIES}", lob)
        if any(s["status"] == AWAITING for s in state.get("claims", {}).values()):
            return go("wait_for_csr", "all other work done; waiting on CSR in FNOL Express")
        return go("finish", "every claim slot is settled")

    # ------------------------------------------------------------------ spokes
    def reconciliation_agent(state: CaseState) -> CaseState:
        docs = [ExtractionDocument.model_validate(d) for d in state["documents"]]
        goldens, notes = reconciliation.reconcile(state["case_id"], docs, tie_breaker)
        slots = {g.lob: {"claim_key": g.claim_key, "lob": g.lob, "golden": g.model_dump(), "status": NEW,
                         "retries": 0} for g in goldens}
        return {"reconciled": True, "claims": slots,
                "history": [f"reconciliation_agent: {len(docs)} JSONs -> "
                            + ", ".join(f"{g.claim_key} ({len(g.fields)} fields, {len(g.conflicts)} conflicts)"
                                        for g in goldens), *[f"  {n}" for n in notes]]}

    def validation_agent(state: CaseState) -> CaseState:
        lob = state["active"]
        slot = state["claims"][lob]
        g = GoldenClaim.model_validate(slot["golden"])
        res, created, notes = validation.run(g, clients.policy, clients.claims, clients.guidewire)
        hist = [f"validation_agent [{lob}]: {n}" for n in notes]
        if created:
            return {"claims": {lob: {"status": CREATED, "verdict": res.verdict.value,
                                     "claim_number": created["claim_number"]}}, "history": hist}
        return {"claims": {lob: {"status": FAILED, "verdict": res.verdict.value, "fields": res.missing,
                                 "reasons": res.reasons, "duplicate_of": res.duplicate_of}},
                "history": hist + [f"validation_agent [{lob}]: reported {res.verdict.value} to orchestrator"]}

    def enrichment_agent(state: CaseState) -> CaseState:
        lob = state["active"]
        slot = state["claims"][lob]
        g, changed, notes = enrichment.enrich(GoldenClaim.model_validate(slot["golden"]),
                                              slot.get("fields", []), clients.customer)
        retries = slot.get("retries", 0) + 1
        stalled = config.STOP_ON_NO_PROGRESS and not changed
        patch = {"golden": g.model_dump(), "retries": retries, "stalled": stalled}
        if not stalled:
            patch["status"] = ENRICHED
        return {"claims": {lob: patch},
                "history": [f"enrichment_agent [{lob}] retry {retries}: {'; '.join(notes)}"]}

    def fnol_express_agent(state: CaseState) -> CaseState:
        lob = state["active"]
        slot = state["claims"][lob]
        g = GoldenClaim.model_validate(slot["golden"])
        reasons = slot.get("reasons", [])
        if slot.get("duplicate_of"):
            reasons = reasons + [f"attach documents to existing claim {slot['duplicate_of']}"]
        high = slot.get("verdict") == Verdict.TRIAGE_REQUIRED.value
        evidence = sorted({c.evidence_uri for f in g.fields.values() for c in f.candidates if c.evidence_uri})
        out = clients.fnol_express.create_draft({
            "claim_key": g.claim_key, "lob": g.lob, "reasons": reasons, "golden_claim": g.model_dump(mode="json"),
            "evidence": evidence, "priority": "HIGH" if high else "NORMAL"})
        return {"claims": {lob: {"status": AWAITING, "draft_id": out["draft_id"]}},
                "history": [f"fnol_express_agent [{lob}]: draft {out['draft_id']} "
                            f"({'HIGH' if high else 'NORMAL'} priority) - {'; '.join(reasons)}"]}

    def wait_for_csr(state: CaseState) -> CaseState:
        waiting = [{"claim_key": s["claim_key"], "draft_id": s.get("draft_id"), "reasons": s.get("reasons", [])}
                   for s in state["claims"].values() if s["status"] == AWAITING]
        # Pause + checkpoint. FNOL Express resumes with:
        #   Command(resume={"claim_key": ..., "action": "resubmit"|"close", "overrides": {...}, "csr_user": ...})
        event: dict[str, Any] = interrupt({"waiting": waiting})
        lob = event["claim_key"].rsplit("-", 1)[1]
        slot = state["claims"][lob]
        if event.get("action") != "resubmit":
            return {"claims": {lob: {"status": CLOSED}},
                    "history": [f"wait_for_csr [{lob}]: CSR closed it - {event.get('reason', '')}"]}
        g = GoldenClaim.model_validate(slot["golden"])
        overrides, user = event.get("overrides", {}), event.get("csr_user", "csr")
        for field, value in overrides.items():
            prev = g.fields.get(field)
            cand = Candidate(value=value, source="CSR", confidence=1.0,
                             evidence_uri=f"fnol-express://{slot.get('draft_id')}/{user}")
            g.fields[field] = GoldenField(value=value, confidence=1.0, status="csr_override",
                                          chosen_by=f"csr:{user}", candidates=[*(prev.candidates if prev else []), cand])
        g.conflicts = [c for c in g.conflicts if c.field not in overrides]
        g.version += 1
        return {"claims": {lob: {"golden": g.model_dump(), "status": RESUBMITTED, "retries": 0, "stalled": False}},
                "history": [f"wait_for_csr [{lob}]: CSR {user} resubmitted v{g.version} "
                            f"with {sorted(overrides)}"]}

    def route_out(state: CaseState) -> CaseState:
        return {"status": f"ROUTED_OUT_{state.get('business_process')}",
                "history": ["route_out: not a claim; sent to the underwriting queue"]}

    def finish(state: CaseState) -> CaseState:
        summary = ", ".join(f"{s['claim_key']}={s['status']}" for _, s in sorted(state["claims"].items()))
        return {"status": "COMPLETED", "history": [f"finish: {summary}"]}

    # ------------------------------------------------------------------ wiring
    g = StateGraph(CaseState)
    spokes = {"reconciliation_agent": reconciliation_agent, "validation_agent": validation_agent,
              "enrichment_agent": enrichment_agent, "fnol_express_agent": fnol_express_agent,
              "wait_for_csr": wait_for_csr}
    g.add_node("receive", receive)
    g.add_node("orchestrator", orchestrator)
    for name, fn in spokes.items():
        g.add_node(name, fn)
        g.add_edge(name, "orchestrator")              # every agent reports back to the hub
    g.add_node("route_out", route_out)
    g.add_node("finish", finish)
    g.add_edge(START, "receive")
    g.add_edge("receive", "orchestrator")
    g.add_conditional_edges("orchestrator", lambda s: s["next"], [*spokes, "route_out", "finish"])
    g.add_edge("route_out", END)
    g.add_edge("finish", END)
    return g.compile(checkpointer=checkpointer)
