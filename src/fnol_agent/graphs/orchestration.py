"""Orchestration agent as a LangGraph supervisor (hub-and-spoke). Design: docs/PIPELINE_DESIGN.md §2-§8.

Every agent reports back to the orchestrator; only the orchestrator decides what runs next:

    receive ─► ORCHESTRATOR ◄───────────────────────────────────────────────────────┐
                 │  no golden JSON yet               ─► reconciliation_agent ────────┤
                 │  golden JSON fails integrity check ─► fnol_express_agent ─────────┤
                 │  NEW / ENRICHED / RESUBMITTED      ─► validation_agent ───────────┤
                 │  VALIDATED                         ─► claim_creation_agent ───────┤  (Kong -> Guidewire)
                 │  VALIDATION_FAILED, loop guard OK  ─► enrichment_agent ───────────┤
                 │  VALIDATION_FAILED, loop guard stop─► fnol_express_agent ─────────┤
                 │  waiting on a CSR                  ─► wait_for_csr (interrupt) ───┘
                 │  submission / not a claim          ─► route_out ─► END
                 └  every claim settled               ─► finish ─► END

`receive` takes the reconciled JSONs from the reconciled_claims container when they exist for the case,
otherwise the per-document extraction JSONs. Agents return patches only: the graph merges them into the
state, checkpoints it, stores each new golden JSON version (reconciled_claims) and records logs and audit.

One email can hold several claims (AUTO, GL, AUTO-2...): each is a claim slot driven independently.
Failure handling (workbook S38): an API that is down or still a placeholder makes the agent report
SYSTEM_UNAVAILABLE and the claim goes to FNOL Express; if FNOL Express is down too, the slot is PARKED.
"""
from __future__ import annotations

import logging
from typing import Any, Optional

import httpx
from langgraph.graph import END, START, StateGraph
from langgraph.types import interrupt

from .. import config
from ..agents import claim_creation, enrichment, loop_control, reconciliation, validation
from ..claim_store import ClaimStore, NullClaimStore, SafeClaimStore
from ..ingest import InputRejected, InputSource, assemble_case, validate_documents
from ..integrations.clients import Clients, UpstreamError
from ..llm import NoopReasoner, Reasoner
from ..models import Candidate, EnrichmentAttempt, ExtractionDocument, GoldenClaim, GoldenField, Hint, Verdict
from ..observability import Auditor, current_context, observe_event, observe_node
from ..state import (AWAITING, CLOSED, CREATED, ENRICHED, FAILED, NEEDS_VALIDATION, NEW, PARKED, RESUBMITTED,
                     VALIDATED, CaseState, merge_claims, new_slot, now)

SYSTEM_ERRORS = (UpstreamError, httpx.HTTPError)
__all__ = ["build_orchestration_graph", "CaseState", "merge_claims"]


def build_orchestration_graph(source: InputSource, clients: Clients, checkpointer=None,
                              tie_breaker: Reasoner | None = None, claim_store: ClaimStore | None = None,
                              auditor: Auditor | None = None):
    reasoner: Reasoner = tie_breaker or NoopReasoner()
    raw_store = claim_store or NullClaimStore()
    store = SafeClaimStore(raw_store)

    # ---- what the logger / auditor record as a node's input (the full state holds every document)
    def case_view(state: CaseState) -> dict:
        return {"request": state.get("request"), "case_id": state.get("case_id"),
                "input_mode": state.get("input_mode"), "business_process": state.get("business_process"),
                "reconciled": state.get("reconciled"), "documents": len(state.get("documents") or []),
                "claims": {k: s.get("status") for k, s in (state.get("claims") or {}).items()}}

    def claim_view(state: CaseState) -> dict:
        key = state.get("active")
        return {"active": key, "claim": (state.get("claims") or {}).get(key)} if key else case_view(state)

    def claim_key_of(state: CaseState) -> Optional[str]:
        slot = (state.get("claims") or {}).get(state.get("active") or "")
        return slot.get("claim_key") if slot else None

    def observed(name: str, fn, kind: str):
        view = claim_view if kind == "agent" else case_view
        return observe_node(name, fn, auditor, kind=kind, input_view=view,
                            claim_key_of=claim_key_of if kind == "agent" else None)

    def persisted(fn):
        """After an agent updates claim slots, store each slot's golden JSON version and status."""
        def run(state: CaseState) -> CaseState:
            out = fn(state)
            for key, patch in (out.get("claims") or {}).items():
                slot = {**(state.get("claims") or {}).get(key, {}), **patch}
                if "golden" in slot:
                    store.record(slot)
            return out
        run.__name__ = fn.__name__
        return run

    def request_of(state: CaseState) -> dict:
        return state.get("request") or {}

    # ------------------------------------------------------------------ receive
    def stored_goldens(case_id: str) -> tuple[list[GoldenClaim], list[str]]:
        """Latest golden JSON per claim from the reconciled_claims container, if it is usable."""
        try:
            records = raw_store.for_case(case_id)
        except Exception as e:                                     # store down: fall back to documents
            return [], [f"receive: reconciled store unavailable ({e}); using extraction JSONs"]
        latest: dict[str, dict] = {}
        for r in records:
            if r["version"] >= latest.get(r["claim_key"], {}).get("version", 0):
                latest[r["claim_key"]] = r
        goldens, notes = [], []
        for key, r in sorted(latest.items()):
            g = GoldenClaim.model_validate(r["golden"])
            issues = reconciliation.check_reconciled(g)
            if issues:
                return [], [f"receive: stored reconciled JSON {key} v{g.version} unusable ({'; '.join(issues)}); "
                            "reconciling from extraction JSONs"]
            goldens.append(g)
        if goldens:
            notes.append(f"receive: reconciled JSON found for {[g.claim_key for g in goldens]}; "
                         "reconciliation skipped")
        return goldens, notes

    def receive(state: CaseState) -> CaseState:
        req = {**request_of(state), "case_ref": state.get("case_ref"), "case_id": state.get("case_id")}
        if state.get("reconciled"):            # request already carries a reconciled golden JSON
            return {"request": req, "input_mode": "reconciled", "status": "RECEIVED", "business_process": "CLAIM",
                    "history": ["receive: reconciled JSON received with the request"]}
        goldens, notes = stored_goldens(state["case_id"]) if state.get("case_id") else ([], [])
        if goldens:
            slots = {g.slot: new_slot(g.model_dump(), g.claim_key, g.lob, stage="STORED") for g in goldens}
            return {"request": req, "input_mode": "reconciled", "business_process": "CLAIM", "reconciled": True,
                    "claims": slots, "status": "RECEIVED", "history": notes}
        try:
            good, errors = validate_documents(source.load_case(state["case_ref"]))
            case_id, docs, anotes = assemble_case(good)
        except (InputRejected, LookupError) as e:          # nothing usable: a person must look at it
            return {"request": req, "case_id": state.get("case_id") or state["case_ref"],
                    "business_process": "REJECTED", "reconciled": False, "claims": {}, "status": "RECEIVED",
                    "history": [*notes, f"receive: input rejected - {e}"]}
        bp, bp_notes = reconciliation.decide_business_process(docs)
        return {"request": req, "case_id": case_id, "input_mode": "extracted",
                "documents": [d.model_dump(by_alias=True) for d in docs], "document_errors": errors,
                "business_process": bp, "reconciled": False, "claims": {}, "status": "RECEIVED",
                "history": [*notes, f"receive: {len(docs)} extraction JSONs, {len(errors)} rejected {errors or ''}".strip(),
                            *anotes, *bp_notes]}

    # ------------------------------------------------------------------ the hub
    def orchestrator(state: CaseState) -> CaseState:
        def go(nxt: str, why: str, key: Optional[str] = None, claims: Optional[dict] = None) -> CaseState:
            label = f" [{key}]" if key else ""
            slot = (state.get("claims") or {}).get(key or "", {})
            # DEBUG: log_node already writes the ROUTE line at INFO; this adds the audit record
            observe_event("decision", nxt, f"DECISION -> {nxt}{label}: {why}", level=logging.DEBUG, auditor=auditor,
                          claim_key=slot.get("claim_key"), reason=why, slot_status=slot.get("status"))
            out: dict[str, Any] = {"next": nxt, "active": key, "history": [f"ORCHESTRATOR -> {nxt}{label}: {why}"]}
            if claims:
                out["claims"] = claims
            return out

        if state.get("business_process") != "CLAIM":
            return go("route_out", f"business process is {state.get('business_process')}")
        if not state.get("reconciled"):
            return go("reconciliation_agent", f"{len(state.get('documents', []))} JSONs not yet reconciled")

        for key, slot in sorted(state.get("claims", {}).items()):
            st = slot["status"]
            if st in NEEDS_VALIDATION:
                if slot.get("integrity") is None:          # first time this golden JSON reaches the hub
                    issues = reconciliation.check_reconciled(GoldenClaim.model_validate(slot["golden"]))
                    if issues:
                        return go("fnol_express_agent", f"reconciled JSON failed integrity check: {issues}", key,
                                  {key: {"integrity": issues, "verdict": Verdict.INVALID.value,
                                         "reasons": [f"reconciled JSON incomplete: {'; '.join(issues)}"]}})
                return go("validation_agent", f"reconciled JSON v{slot['golden']['version']} ready ({st})", key,
                          {key: {"integrity": []}} if slot.get("integrity") is None else None)
            if st == VALIDATED:
                return go("claim_creation_agent", "validation passed; create the claim through Kong", key)
            if st == FAILED:
                reason = loop_control.stop_reason(slot)
                lp = slot.get("loop") or {}
                observe_event("loop_guard", "stop" if reason else "continue",
                              f"LOOP GUARD [{key}] {'stop: ' + reason if reason else 'continue'} "
                              f"(attempt {lp.get('iteration', 0)}/{config.MAX_RETRIES}, verdict {slot.get('verdict')})",
                              auditor=auditor, claim_key=slot.get("claim_key"), iteration=lp.get("iteration", 0),
                              reason=reason, verdict=slot.get("verdict"),
                              fingerprints=(lp.get("fingerprints") or [])[-3:])
                if reason:
                    loop = {**(slot.get("loop") or {}), "stop_reason": reason}
                    return go("fnol_express_agent", reason, key, {key: {"loop": loop}})
                it = (slot.get("loop") or {}).get("iteration", 0)
                return go("enrichment_agent", f"{slot['verdict']} {slot.get('fields')}, "
                                              f"attempt {it + 1}/{config.MAX_RETRIES}", key)
        if any(s["status"] == AWAITING for s in state.get("claims", {}).values()):
            return go("wait_for_csr", "all other work done; waiting on CSR in FNOL Express")
        return go("finish", "every claim slot is settled")

    # ------------------------------------------------------------------ spokes
    def reconciliation_agent(state: CaseState) -> CaseState:
        docs = [ExtractionDocument.model_validate(d) for d in state["documents"]]
        goldens, notes = reconciliation.reconcile(state["case_id"], docs, reasoner)
        slots = {g.slot: new_slot(g.model_dump(), g.claim_key, g.lob) for g in goldens}
        return {"reconciled": True, "claims": slots,
                "history": [f"reconciliation_agent: {len(docs)} JSONs -> "
                            + ", ".join(f"{g.claim_key} ({len(g.fields)} fields, {len(g.conflicts)} conflicts)"
                                        for g in goldens), *[f"  {n}" for n in notes]]}

    def validation_agent(state: CaseState) -> CaseState:
        key = state["active"]
        slot = state["claims"][key]
        g = GoldenClaim.model_validate(slot["golden"])
        loop = dict(slot.get("loop") or {})
        try:
            res, notes = validation.run(g, clients.policy, clients.claims)
        except SYSTEM_ERRORS as e:
            return {"claims": {key: {"status": FAILED, "verdict": Verdict.SYSTEM_UNAVAILABLE.value, "fields": [],
                                     "reasons": [str(e)], "duplicate_of": None,
                                     "validation": {"verdict": Verdict.SYSTEM_UNAVAILABLE.value, "hints": []}}},
                    "history": [f"validation_agent [{key}]: SYSTEM_UNAVAILABLE - {e}"]}
        hist = [f"validation_agent [{key}]: {n}" for n in notes]
        common = {"verdict": res.verdict.value, "reasons": res.reasons, "validation": res.model_dump(mode="json")}
        if res.verdict == Verdict.PASS:
            return {"claims": {key: {**common, "status": VALIDATED, "fields": []}}, "history": hist}
        loop["fingerprints"] = [*(loop.get("fingerprints") or []), res.fingerprint()]
        return {"claims": {key: {**common, "status": FAILED, "fields": res.missing,
                                 "duplicate_of": res.duplicate_of, "loop": loop}},
                "history": hist + [f"validation_agent [{key}]: reported {res.verdict.value} to orchestrator"]}

    def claim_creation_agent(state: CaseState) -> CaseState:
        key = state["active"]
        g = GoldenClaim.model_validate(state["claims"][key]["golden"])
        try:
            res, sent, notes = claim_creation.create(g, clients.guidewire, request_of(state).get("transaction_id"),
                                                     current_context().get("run_id"))
        except SYSTEM_ERRORS as e:
            return {"claims": {key: {"status": FAILED, "verdict": Verdict.CREATE_FAILED.value,
                                     "reasons": [f"claim creation failed: {e}"], "claim": {"error": str(e)}}},
                    "history": [f"claim_creation_agent [{key}]: CREATE_FAILED - {e}"]}
        return {"claims": {key: {"status": CREATED, "claim_number": res.claim_number,
                                 "claim": {"request": sent, "response": res.model_dump()}}},
                "history": [f"claim_creation_agent [{key}]: {n}" for n in notes]}

    def enrichment_agent(state: CaseState) -> CaseState:
        key = state["active"]
        slot = state["claims"][key]
        loop = dict(slot.get("loop") or {})
        iteration = loop.get("iteration", 0) + 1
        loop.update(iteration=iteration, started_at=loop.get("started_at") or now())
        hints = [Hint.model_validate(h) for h in (slot.get("validation") or {}).get("hints", [])]
        try:
            g, attempt, notes = enrichment.run(GoldenClaim.model_validate(slot["golden"]), hints, clients, iteration)
        except SYSTEM_ERRORS as e:
            attempt = EnrichmentAttempt(iteration=iteration, hints=hints, unresolved=[h.field for h in hints])
            return {"claims": {key: {"retries": iteration, "loop": loop, "verdict": Verdict.SYSTEM_UNAVAILABLE.value,
                                     "enrichment": [*(slot.get("enrichment") or []), attempt.model_dump()],
                                     "reasons": [*slot.get("reasons", []), f"enrichment unavailable: {e}"]}},
                    "history": [f"enrichment_agent [{key}] attempt {iteration}: SYSTEM_UNAVAILABLE - {e}"]}
        patch: dict[str, Any] = {"golden": g.model_dump(), "retries": iteration, "loop": loop,
                                 "enrichment": [*(slot.get("enrichment") or []), attempt.model_dump()]}
        if attempt.changed:
            patch.update(status=ENRICHED, stage="ENRICHED")             # back to validation
        else:
            # nothing new to validate: the result would be the same, so count it as a repeat for the guard
            prints = loop.get("fingerprints") or []
            loop["fingerprints"] = [*prints, prints[-1]] if prints else prints
        return {"claims": {key: patch},
                "history": [f"enrichment_agent [{key}] attempt {iteration}: {'; '.join(notes)}"]}

    def fnol_express_agent(state: CaseState) -> CaseState:
        key = state["active"]
        slot = state["claims"][key]
        g = GoldenClaim.model_validate(slot["golden"])
        reasons = list(slot.get("reasons", []))
        if slot.get("duplicate_of"):
            reasons.append(f"attach documents to existing claim {slot['duplicate_of']}")
        stop = (slot.get("loop") or {}).get("stop_reason")
        if stop and not stop.startswith("NOT_RETRYABLE"):
            reasons.append(f"automation stopped: {stop}")
        high = slot.get("verdict") == Verdict.TRIAGE_REQUIRED.value
        evidence = sorted({c.evidence_uri for f in g.fields.values() for c in f.candidates if c.evidence_uri})
        reasons += [f"text analysis: {t.flag} - \"{t.evidence}\" ({t.document_id})" for t in g.text_findings]
        summary = reasoner.csr_summary(g, slot.get("verdict", ""), reasons)
        recommendations = [{"field": c.field, "value": c.recommended.value, "source": c.recommended.source,
                            "document_id": c.recommended.document_id}
                           for c in g.conflicts if c.recommended is not None]
        priority = "HIGH" if high else "NORMAL"
        checks = [{"check": c["check"], "status": c["status"], "code": c.get("code"), "message": c.get("message")}
                  for c in (slot.get("validation") or {}).get("checks", [])]
        try:
            out = clients.fnol_express.create_draft({
                "claim_key": g.claim_key, "lob": g.lob, "reasons": reasons, "summary": summary,
                "recommendations": recommendations, "golden_claim": g.model_dump(mode="json"),
                "evidence": evidence, "priority": priority, "validation_checks": checks,
                "enrichment_attempts": slot.get("enrichment") or []})
        except SYSTEM_ERRORS as e:
            return {"claims": {key: {"status": PARKED, "parked_reason": str(e), "reasons": reasons}},
                    "history": [f"fnol_express_agent [{key}]: PARKED - FNOL Express unavailable ({e}); "
                                f"case kept for re-run. Reasons: {'; '.join(reasons)}"]}
        return {"claims": {key: {"status": AWAITING, "draft_id": out["draft_id"], "summary": summary,
                                 "reasons": reasons,
                                 "fnol_express": {"draft_id": out["draft_id"], "priority": priority}}},
                "history": [f"fnol_express_agent [{key}]: draft {out['draft_id']} "
                            f"({priority} priority) - {'; '.join(reasons)}"]
                + ([f"fnol_express_agent [{key}]: summary for CSR - {summary}"] if summary else [])}

    def wait_for_csr(state: CaseState) -> CaseState:
        waiting = [{"claim_key": s["claim_key"], "draft_id": s.get("draft_id"), "reasons": s.get("reasons", [])}
                   for s in state["claims"].values() if s["status"] == AWAITING]
        # Pause + checkpoint. FNOL Express resumes with:
        #   Command(resume={"claim_key": ..., "action": "resubmit"|"close", "overrides": {...}, "csr_user": ...})
        event: dict[str, Any] = interrupt({"waiting": waiting})
        key = next(k for k, s in state["claims"].items() if s["claim_key"] == event["claim_key"])
        slot = state["claims"][key]
        if event.get("action") != "resubmit":
            return {"claims": {key: {"status": CLOSED}},
                    "history": [f"wait_for_csr [{key}]: CSR closed it - {event.get('reason', '')}"]}
        g = GoldenClaim.model_validate(slot["golden"])
        overrides, user = event.get("overrides", {}), event.get("csr_user", "csr")
        for field, value in overrides.items():
            prev = g.fields.get(field)
            cand = Candidate(value=value, source="CSR", confidence=1.0,
                             evidence_uri=f"fnol-express://{slot.get('draft_id')}/{user}")
            g.fields[field] = GoldenField(value=value, confidence=1.0, status="csr_override",
                                          chosen_by=f"csr:{user}", candidates=[*(prev.candidates if prev else []), cand])
        g.conflicts = [c for c in g.conflicts if c.field not in overrides]
        g.text_findings = [t for t in g.text_findings if t.flag not in overrides]   # CSR ruled on that flag
        g.version += 1
        return {"claims": {key: {"golden": g.model_dump(), "status": RESUBMITTED, "stage": "CSR_RESUBMITTED",
                                 "retries": 0, "verdict": None, "reasons": [], "duplicate_of": None,
                                 "loop": {"iteration": 0, "fingerprints": []}}},
                "history": [f"wait_for_csr [{key}]: CSR {user} resubmitted v{g.version} with {sorted(overrides)}"]}

    def route_out(state: CaseState) -> CaseState:
        bp = state.get("business_process")
        if bp == "SUBMISSION":
            # TODO(S07 / D13): post to the underwriting queue once its API is available
            return {"status": "ROUTED_OUT_SUBMISSION",
                    "history": ["route_out: new-business submission; for the underwriting queue"]}
        return {"status": f"MANUAL_REVIEW_{bp}",
                "history": [f"route_out: business process {bp}; needs manual review (not auto-processed)"]}

    def finish(state: CaseState) -> CaseState:
        claims = state["claims"]
        summary = ", ".join(f"{s['claim_key']}={s['status']}" for _, s in sorted(claims.items()))
        parked = any(s["status"] == PARKED for s in claims.values())
        return {"status": "PARKED" if parked else "COMPLETED", "history": [f"finish: {summary}"]}

    # ------------------------------------------------------------------ wiring
    g = StateGraph(CaseState)
    spokes = {"reconciliation_agent": reconciliation_agent, "validation_agent": validation_agent,
              "claim_creation_agent": claim_creation_agent, "enrichment_agent": enrichment_agent,
              "fnol_express_agent": fnol_express_agent, "wait_for_csr": wait_for_csr}
    g.add_node("receive", observed("receive", receive, "node"))
    g.add_node("orchestrator", observed("orchestrator", orchestrator, "router"))
    for name, fn in spokes.items():
        g.add_node(name, observed(name, persisted(fn), "agent"))
        g.add_edge(name, "orchestrator")              # every agent reports back to the hub
    g.add_node("route_out", observed("route_out", route_out, "node"))
    g.add_node("finish", observed("finish", finish, "node"))
    g.add_edge(START, "receive")
    g.add_edge("receive", "orchestrator")
    g.add_conditional_edges("orchestrator", lambda s: s["next"], [*spokes, "route_out", "finish"])
    g.add_edge("route_out", END)
    g.add_edge("finish", END)
    return g.compile(checkpointer=checkpointer)
