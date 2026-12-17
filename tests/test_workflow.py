import json
from pathlib import Path

import jsonschema
import pytest

from fnol_agent import config
from fnol_agent.agents import claim_creation, enrichment, reconciliation, stp_gate, validation
from fnol_agent.ingest import FolderSource, validate_documents
from fnol_agent.integrations.guidewire_mapper import to_guidewire
from fnol_agent.mock_services import app as mock
from fnol_agent.models import Candidate, ExtractionDocument, GoldenClaim, GoldenField, Verdict
from fnol_agent.normalize import normalize_date
from fnol_agent.orchestrator import default_orchestrator, local_clients

ROOT = Path(__file__).resolve().parents[1]
SAMPLES = ROOT / "samples"


@pytest.fixture(autouse=True)
def _reset_mock():
    mock.reset()


def load(case):
    docs, errs = validate_documents(FolderSource(SAMPLES).load_case(case))
    assert not errs
    return docs


# ---------------- contracts ----------------
def test_every_sample_matches_json_schema():
    schema = json.loads((ROOT / "schemas/extraction_document.schema.json").read_text())
    files = list(SAMPLES.glob("*/*.json"))
    assert len(files) == 22
    for p in files:
        jsonschema.validate(json.loads(p.read_text()), schema)


def test_malformed_document_is_rejected_not_the_case():
    raw = FolderSource(SAMPLES).load_case("case_01_auto_stp")
    raw[0] = {**raw[0], "unexpected": 1}
    good, errs = validate_documents(raw)
    assert len(good) == 3 and len(errs) == 1


@pytest.mark.parametrize("raw,iso", [("12/02/2026", "2026-12-02"), ("06-12-2026", "2026-12-06"),
                                     ("2 Dec 2026", "2026-12-02"), ("2026-12-02", "2026-12-02")])
def test_dates_normalise(raw, iso):
    assert normalize_date(raw) == iso


# ---------------- reconciliation ----------------
def test_mixed_email_splits_into_auto_and_gl_and_moves_dashcam():
    goldens, notes = reconciliation.reconcile("EM-1002", load("case_02_auto_gl_mixed"))
    by_lob = {g.lob: g for g in goldens}
    assert set(by_lob) == {"AUTO", "GL"}
    assert "EM-1002-D05" in by_lob["AUTO"].document_ids          # dashcam reassigned
    assert "EM-1002-D05" not in by_lob["GL"].document_ids
    assert "EM-1002-D07" in by_lob["GL"].document_ids and "EM-1002-D07" in by_lob["AUTO"].document_ids  # email shared
    assert by_lob["AUTO"].siblings == ["EM-1002-GL"]


def test_date_disagreement_between_strong_sources_is_a_conflict():
    (g,), _ = reconciliation.reconcile("EM-1003", load("case_03_auto_conflict"))
    assert [c.field for c in g.conflicts] == ["date_of_loss"]


def test_free_text_wording_and_weak_email_values_do_not_conflict():
    (g,), _ = reconciliation.reconcile("EM-1001", load("case_01_auto_stp"))
    assert g.conflicts == []
    assert g.fields["loss_location"].chosen_by == "source_priority"
    assert g.fields["date_of_loss"].chosen_by == "agreement"           # 3 formats, one date
    assert g.value("insured_phone") == "+919845011223"


def test_submission_bundle_is_not_a_claim():
    bp, _ = reconciliation.decide_business_process(load("case_04_submission"))
    assert bp == "SUBMISSION"


# ---------------- validation + STP ----------------
def _golden(case, lob="AUTO") -> GoldenClaim:
    docs = load(case)
    goldens, _ = reconciliation.reconcile(docs[0].case_id, docs)
    return next(g for g in goldens if g.lob == lob)


def test_loss_outside_policy_period_is_invalid():
    c = local_clients()
    g = _golden("case_01_auto_stp")
    g.fields["date_of_loss"] = GoldenField(value="2025-06-01", confidence=0.99)
    assert validation.validate(g, c.policy, c.claims).verdict == Verdict.INVALID


def test_missing_field_is_reported_for_enrichment():
    c = local_clients()
    g = _golden("case_01_auto_stp")
    del g.fields["driver_name"]
    res = validation.validate(g, c.policy, c.claims)
    assert res.verdict == Verdict.MISSING_REQUIRED and res.missing == ["driver_name"]


def test_validation_only_validates_and_claim_creation_uses_kong_contract():
    c = local_clients()
    g = _golden("case_01_auto_stp")
    res, _ = validation.run(g, c.policy, c.claims)
    assert res.verdict == Verdict.PASS and [x.status for x in res.checks] == ["PASS"] * 6
    assert not mock.CREATED                                            # validation never creates a claim
    out, sent, _ = claim_creation.create(g, c.guidewire, transaction_id="TX-1", correlation_id="run-1")
    assert out.claim_number.startswith("CLM-AU-")
    assert sent["headers"] == {"Idempotency-Key": "EM-1001-AUTO", "X-Transaction-Id": "TX-1",
                               "X-Correlation-Id": "run-1"}
    res, _ = validation.run(_golden("case_06_low_confidence"), c.policy, c.claims)
    assert res.verdict == Verdict.LOW_CONFIDENCE and res.missing == ["insured_phone", "vehicle_vin"]
    assert {(h.code, h.field) for h in res.hints} == {("LOW_CONFIDENCE", "insured_phone"),
                                                       ("LOW_CONFIDENCE", "vehicle_vin")}


def test_enrichment_confirms_low_confidence_and_never_overwrites():
    c = local_clients()
    g = _golden("case_06_low_confidence")
    g2, changed, _ = enrichment.enrich(g, ["insured_phone", "vehicle_vin"], c.customer)
    assert changed and g2.fields["insured_phone"].confidence == 1.0
    g.fields["vehicle_vin"].value = "MALBM51BLAM999999"          # documents now disagree with the system
    g3, _, _ = enrichment.enrich(g, ["vehicle_vin"], c.customer)
    assert g3.value("vehicle_vin") == "MALBM51BLAM999999" and [x.field for x in g3.conflicts] == ["vehicle_vin"]


def test_stp_rejects_claim_built_mostly_from_email_body():
    g = _golden("case_01_auto_stp")
    for f in config.REQUIRED_FIELDS["AUTO"][:4]:
        g.fields[f] = GoldenField(value=g.value(f), confidence=0.99,
                                  candidates=[Candidate(value=g.value(f), source="EMAIL_BODY", confidence=0.99)])
    r = stp_gate.evaluate(g)
    assert not r.passed and r.email_only_share == 0.5


def test_stp_rejects_low_confidence():
    g = _golden("case_01_auto_stp")
    g.fields["vehicle_vin"].confidence = 0.9
    assert not stp_gate.evaluate(g).passed


# ---------------- Guidewire integration ----------------
def test_claim_create_is_idempotent():
    gw = local_clients().guidewire
    body = to_guidewire(_golden("case_01_auto_stp"))
    first = gw.create_claim("EM-1001-AUTO", body)
    second = gw.create_claim("EM-1001-AUTO", body)
    assert first["claim_number"] == second["claim_number"]


def test_gateway_timeout_recovers_without_duplicate():
    gw = local_clients().guidewire
    body = {"external_ref": "EM-9999-AUTO", "lob": "AUTO", "policy_number": "PA-SLOW-0001",
            "date_of_loss": "2026-12-01", "payload": {}}
    out = gw.create_claim("EM-9999-AUTO", body)
    assert out.get("recovered_after", "").startswith("504")
    assert len(mock.CREATED) == 1


# ---------------- orchestration (end to end) ----------------
def _hops(outcome):
    return [h.split(" -> ")[1].split(":")[0].split(" ")[0] for h in outcome.history if h.startswith("ORCHESTRATOR")]


def test_end_to_end_outcomes_and_csr_resume(tmp_path):
    orch = default_orchestrator(SAMPLES, tmp_path / "cp.db")
    cases = {p.name: orch.run_case(str(p)) for p in sorted(SAMPLES.iterdir()) if p.is_dir()}
    res = {c.claim_key: c for o in cases.values() for c in o.claims}
    assert res["EM-1001-AUTO"].status == "CLAIM_CREATED"
    assert res["EM-1002-AUTO"].status == "CLAIM_CREATED" and res["EM-1002-AUTO"].retries == 1
    assert res["EM-1002-GL"].status == "AWAITING_CSR"                         # injury triage
    assert res["EM-1003-AUTO"].status == "AWAITING_CSR"                       # date conflict
    assert res["EM-1005-AUTO"].status == "AWAITING_CSR"                       # duplicate -> CSR attaches docs
    assert res["EM-1006-AUTO"].status == "CLAIM_CREATED" and res["EM-1006-AUTO"].retries == 1
    assert cases["case_04_submission"].status == "ROUTED_OUT_SUBMISSION"
    assert len(mock.DRAFTS) == 3

    fixed = orch.csr_resubmit("EM-1003-AUTO", {"date_of_loss": "2026-12-02"})
    assert fixed.status == "COMPLETED" and fixed.claims[0].status == "CLAIM_CREATED"


def test_orchestrator_routes_every_hop():
    orch = default_orchestrator(SAMPLES)
    out = orch.run_case("case_02_auto_gl_mixed")
    assert _hops(out) == ["reconciliation_agent",
                          "validation_agent", "enrichment_agent", "validation_agent",          # AUTO
                          "claim_creation_agent",
                          "validation_agent", "enrichment_agent", "validation_agent",          # GL
                          "fnol_express_agent", "wait_for_csr"]


def test_reconciled_input_skips_reconciliation():
    orch = default_orchestrator(SAMPLES)
    out = orch.run_reconciled(_golden("case_01_auto_stp"))
    assert _hops(out)[0] == "validation_agent" and out.claims[0].status == "CLAIM_CREATED"


def test_loop_stops_after_five_attempts(monkeypatch):
    """An enrichment source that keeps answering but never satisfies validation: the cap is MAX_RETRIES (5)."""
    monkeypatch.setattr(config, "STOP_ON_NO_PROGRESS", False)
    monkeypatch.setattr(config, "LOOP_REPEAT_LIMIT", 10)
    monkeypatch.setattr(config, "ENRICHABLE_FIELDS", config.ENRICHABLE_FIELDS | {"driver_name"})
    monkeypatch.setattr(config, "ENRICHMENT_ACTIONS", {
        "customer_lookup": {**config.ENRICHMENT_ACTIONS["customer_lookup"],
                            "provides": {**config.ENRICHMENT_ACTIONS["customer_lookup"]["provides"],
                                         "driver_name": "driver_name"}}})
    g = _golden("case_01_auto_stp")
    del g.fields["driver_name"]
    out = default_orchestrator(SAMPLES).run_reconciled(g)
    assert _hops(out).count("enrichment_agent") == 5
    assert _hops(out)[-2:] == ["fnol_express_agent", "wait_for_csr"]
    assert out.claims[0].status == "AWAITING_CSR" and out.claims[0].retries == 5
    assert any("MAX_RETRIES" in r for r in out.claims[0].reasons)


def test_same_failure_twice_stops_the_loop(monkeypatch):
    monkeypatch.setattr(config, "STOP_ON_NO_PROGRESS", False)
    monkeypatch.setattr(config, "ENRICHABLE_FIELDS", config.ENRICHABLE_FIELDS | {"driver_name"})
    monkeypatch.setattr(config, "ENRICHMENT_ACTIONS", {
        "customer_lookup": {**config.ENRICHMENT_ACTIONS["customer_lookup"],
                            "provides": {**config.ENRICHMENT_ACTIONS["customer_lookup"]["provides"],
                                         "driver_name": "driver_name"}}})
    g = _golden("case_01_auto_stp")
    del g.fields["driver_name"]
    out = default_orchestrator(SAMPLES).run_reconciled(g)
    assert _hops(out).count("enrichment_agent") == 1
    assert any("REPEATED_FAILURE" in r for r in out.claims[0].reasons)


def test_unfixable_field_goes_straight_to_fnol_express():
    g = _golden("case_01_auto_stp")
    del g.fields["driver_name"]                                  # no system of record can supply it
    out = default_orchestrator(SAMPLES).run_reconciled(g)
    assert _hops(out).count("enrichment_agent") == 0 and out.claims[0].status == "AWAITING_CSR"
    assert any("NO_ACTIONABLE_HINT" in r for r in out.claims[0].reasons)
