"""Intake queue, stored reconciled JSON, claim grouping, strategies, loop guard and circuit breakers."""
from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from pydantic import ValidationError

from fnol_agent import config
from fnol_agent.agents import enrichment, reconciliation
from fnol_agent.api import create_app
from fnol_agent.claim_store import InMemoryClaimStore
from fnol_agent.ingest import FolderSource, validate_documents
from fnol_agent.integrations.clients import Clients, IntegrationPending, UpstreamError, build_clients
from fnol_agent.integrations.resilience import Breakers, CircuitOpen
from fnol_agent.intake import InMemoryRequestQueue, IntakeService, RequestStatus
from fnol_agent.intake.models import utcnow
from fnol_agent.mock_services import app as mock
from fnol_agent.models import Candidate, GoldenField, Hint, split_claim_key
from fnol_agent.orchestrator import Orchestrator, build_intake, default_orchestrator
from fnol_agent.settings import Settings

SAMPLES = Path(__file__).resolve().parents[1] / "samples"


@pytest.fixture(autouse=True)
def _reset_mock():
    mock.reset()


def _docs(case):
    docs, errs = validate_documents(FolderSource(SAMPLES).load_case(case))
    assert not errs
    return docs


def _hops(out):
    return [h.split(" -> ")[1].split(":")[0].split(" ")[0] for h in out.history if h.startswith("ORCHESTRATOR")]


# ------------------------------------------------------------------ intake
def _svc():
    return IntakeService(InMemoryRequestQueue(), default_orchestrator(SAMPLES))


def test_payload_schema_is_enforced_and_transaction_id_is_idempotent():
    svc = _svc()
    with pytest.raises(ValidationError):
        svc.submit({"transaction_id": "TX-1", "case_id": "EM-1001", "unexpected": 1})
    with pytest.raises(ValidationError):
        svc.submit({"transaction_id": "bad id!", "case_id": "EM-1001"})
    rec, created = svc.submit({"transaction_id": "TX-1", "case_id": "EM-1001", "case_ref": "case_01_auto_stp"})
    assert created and rec.status == RequestStatus.READY
    again, created = svc.submit({"transaction_id": "TX-1", "case_id": "EM-9999"})
    assert not created and again.case_id == "EM-1001"


def test_queue_is_fifo_and_outcomes_map_to_request_statuses():
    svc = _svc()
    for tx, case, ref in [("TX-01", "EM-1001", "case_01_auto_stp"), ("TX-02", "EM-1002", "case_02_auto_gl_mixed"),
                          ("TX-03", "EM-1001", "case_01_auto_stp"), ("TX-04", "EM-1004", "case_04_submission"),
                          ("TX-05", "EM-9999", "missing")]:
        svc.submit({"transaction_id": tx, "case_id": case, "case_ref": ref})
    done = svc.drain()
    assert [r.transaction_id for r in done] == ["TX-01", "TX-02", "TX-03", "TX-04", "TX-05"]
    assert [(r.status.value, r.reason_code) for r in done] == [
        ("CLAIM_CREATED", "CREATED"), ("WAITING", "AWAITING_CSR"), ("DUPLICATE", "DUPLICATE_CASE"),
        ("REJECTED", "ROUTED_OUT_SUBMISSION"), ("REJECTED", "NO_INPUT")]
    assert done[0].result["claims"][0]["claim_number"].startswith("CLM-AU-") and done[0].run_id
    out = svc.orch.csr_close("EM-1002-GL", "bodily injury adjuster")
    assert svc.on_case_outcome(out).status == RequestStatus.PARTIALLY_CREATED


def test_stale_and_pending_documents_prechecks():
    svc = _svc()
    old = (utcnow() - timedelta(hours=config.REQUEST_MAX_AGE_HOURS + 1)).isoformat()
    svc.submit({"transaction_id": "TX-OLD", "case_id": "EM-1001", "case_ref": "case_01_auto_stp",
                "submitted_at": old})
    svc.submit({"transaction_id": "TX-PEND", "case_id": "EM-1006", "case_ref": "case_06_low_confidence",
                "document_ids": ["EM-1006-D01", "EM-1006-D09"]})
    old_rec, pend = svc.process_next(), svc.process_next()
    assert (old_rec.status, old_rec.reason_code) == (RequestStatus.REJECTED, "STALE_REQUEST")
    assert (pend.status, pend.reason_code, pend.deferrals) == (RequestStatus.READY, "DOCUMENTS_PENDING", 1)
    assert svc.process_next() is None                                   # deferred: not available yet
    pend.deferrals, pend.available_at = 5, utcnow().isoformat()
    assert svc.process_next().reason_code == "DOCUMENTS_MISSING"


def test_expired_lease_puts_request_back():
    q = InMemoryRequestQueue()
    svc = IntakeService(q, default_orchestrator(SAMPLES))
    svc.submit({"transaction_id": "TX-L", "case_id": "EM-1001", "case_ref": "case_01_auto_stp"})
    rec = q.claim_next("crashed-worker")
    rec.lease_until = (utcnow() - timedelta(seconds=1)).isoformat()
    assert q.requeue_expired() == 1 and q.get("TX-L").status == RequestStatus.READY


def test_request_api():
    orch = default_orchestrator(SAMPLES)
    app = create_app(orchestrator=orch, settings=Settings(), intake=build_intake(orch, Settings()))
    with TestClient(app) as http:
        assert http.post("/requests", json={"transaction_id": "TX-A1", "case_id": "EM 1"}).status_code == 422
        body = {"transaction_id": "TX-A1", "case_id": "EM-1001", "case_ref": "case_01_auto_stp"}
        assert http.post("/requests", json=body).status_code == 202
        assert http.post("/requests", json=body).status_code == 200
        assert http.get("/requests", params={"status": "READY"}).json()[0]["transaction_id"] == "TX-A1"
        assert http.post("/requests/process-next").json()["status"] == "CLAIM_CREATED"
        assert http.get("/requests/TX-A1").json()["result"]["claims"][0]["status"] == "CLAIM_CREATED"
        assert http.post("/requests/process-next").json() == {"status": "EMPTY"}
        assert "circuit_breakers" in http.get("/health").json()


# ------------------------------------------------------------------ reconciled JSON from the store
def test_stored_reconciled_json_skips_reconciliation():
    store = InMemoryClaimStore()
    clients = build_clients("mock")
    Orchestrator(FolderSource(SAMPLES), clients, claim_store=store).run_case("case_03_auto_conflict")
    out = Orchestrator(FolderSource(SAMPLES), clients, claim_store=store).run_case("case_03_auto_conflict")
    assert "reconciliation_agent" not in _hops(out) and _hops(out)[0] == "validation_agent"
    assert any("reconciled JSON found" in h for h in out.history)


def test_incomplete_reconciled_json_goes_to_a_csr():
    docs = _docs("case_01_auto_stp")
    (g,), _ = reconciliation.reconcile("EM-1001", docs)
    g.document_ids = []
    out = default_orchestrator(SAMPLES).run_reconciled(g)
    assert _hops(out) == ["fnol_express_agent", "wait_for_csr"]
    assert "no source documents" in out.claims[0].reasons[0]


# ------------------------------------------------------------------ reconciliation
def test_two_auto_claims_in_one_email_are_split():
    docs = _docs("case_01_auto_stp")
    second = docs[0].model_copy(deep=True)
    second.document_id = "EM-1001-D09"
    second.extraction.fields["policy_number"].value = "PA-100777"
    second.extraction.fields["vehicle_vin"].value = "2T1BURHE5JC012345"
    goldens, notes = reconciliation.reconcile("EM-1001", [*docs, second])
    assert [g.claim_key for g in goldens] == ["EM-1001-AUTO", "EM-1001-AUTO-2"]
    assert goldens[1].value("policy_number") == "PA-100777" and "EM-1001-D09" not in goldens[0].document_ids
    assert any("2 claims in one email" in n for n in notes)
    assert split_claim_key("EM-1001-AUTO-2") == ("EM-1001", "AUTO-2")


def test_weighted_strategy_lets_agreeing_sources_outvote_priority(monkeypatch):
    cands = [Candidate(value="Pune", source="ACORD_2", document_id="a", confidence=0.80),
             Candidate(value="Mumbai", source="POLICE_REPORT", document_id="b", confidence=0.85),
             Candidate(value="Mumbai", source="REPAIR_ESTIMATE", document_id="c", confidence=0.85)]
    assert reconciliation.merge_field("garage_city", cands)[0].value == "Pune"          # priority_first
    monkeypatch.setattr(config, "RECONCILIATION_STRATEGY", "weighted_score")
    gf, conflict = reconciliation.merge_field("garage_city", cands)
    assert (gf.value, gf.chosen_by, conflict) == ("Mumbai", "weighted_score", None)


def test_custom_document_priority(monkeypatch):
    monkeypatch.setattr(config, "DEFAULT_PRIORITY", ["EMAIL_BODY", "ACORD_2", "POLICE_REPORT"])
    cands = [Candidate(value="A road", source="ACORD_2", confidence=0.9),
             Candidate(value="B street", source="EMAIL_BODY", confidence=0.8)]
    assert reconciliation.merge_field("loss_location", cands)[0].value == "B street"


# ------------------------------------------------------------------ enrichment
def test_invalid_vin_is_replaced_from_system_of_record_with_provenance():
    (g,), _ = reconciliation.reconcile("EM-1001", _docs("case_01_auto_stp"))
    g.fields["vehicle_vin"] = GoldenField(value="1HGCM8263", confidence=0.97)
    g2, attempt, _ = enrichment.run(g, [Hint(code="INVALID_FORMAT", field="vehicle_vin")], build_clients("mock"))
    assert g2.value("vehicle_vin") == "1HGCM82633A004352" and g2.fields["vehicle_vin"].chosen_by.endswith("invalid")
    assert attempt.calls[0].request == {"policy_number": "PA-100245"} and attempt.changed


# ------------------------------------------------------------------ resilience
def test_claim_creation_failure_goes_to_fnol_express():
    mocks = build_clients("mock")
    from fnol_agent.integrations.placeholders import ClaimCreationAPIPlaceholder
    clients = Clients(mocks.policy, mocks.claims, mocks.customer, ClaimCreationAPIPlaceholder(), mocks.fnol_express,
                      mocks.http)
    out = Orchestrator(FolderSource(SAMPLES), clients, breakers=Breakers()).run_case("case_01_auto_stp")
    assert _hops(out)[-3:] == ["claim_creation_agent", "fnol_express_agent", "wait_for_csr"]
    assert out.claims[0].verdict == "CREATE_FAILED"


def test_circuit_breaker_opens_after_repeated_failures(monkeypatch):
    monkeypatch.setattr(config, "BREAKER_FAILURE_THRESHOLD", 2)

    class Down:
        calls = 0

        def get(self, pn):
            Down.calls += 1
            raise UpstreamError("policy API 503")

    breakers = Breakers()
    api = breakers.wrap(Down(), "policy")
    for _ in range(2):
        with pytest.raises(UpstreamError):
            api.get("PA-1")
    with pytest.raises(CircuitOpen):
        api.get("PA-1")
    assert Down.calls == 2 and breakers.status()["policy"]["state"] == "open"

    class Pending:
        def get(self, pn):
            raise IntegrationPending("not built")
    pending = breakers.wrap(Pending(), "pending")
    for _ in range(3):
        with pytest.raises(IntegrationPending):
            pending.get("x")
    assert breakers.status()["pending"]["state"] == "closed"           # a placeholder is not an outage
