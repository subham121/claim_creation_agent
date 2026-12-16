"""Azure wiring: Cosmos DB adapters, business-rule overrides, Foundry/Azure OpenAI reasoning (with a fake
chat model), placeholder integrations, failure handling and the App Service API. No Azure access needed."""
import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from fnol_agent import config
from fnol_agent.api import create_app
from fnol_agent.azure_cosmos import CosmosConfigStore, CosmosInputSource
from fnol_agent.integrations.clients import Clients, build_clients
from fnol_agent.integrations.placeholders import PolicyAPIPlaceholder
from fnol_agent.llm import (AzureOpenAIReasoner, CsrSummary, TieBreakChoice, TriageAnalysis, TriageSignal,
                            build_chat_model)
from fnol_agent.mock_services import app as mock
from fnol_agent.orchestrator import Orchestrator, UnknownClaim, default_orchestrator
from fnol_agent.settings import AzureOpenAISettings, Settings

ROOT = Path(__file__).resolve().parents[1]
SAMPLES = ROOT / "samples"


@pytest.fixture(autouse=True)
def _reset():
    mock.reset()
    config.apply_overrides({}, "defaults")
    yield
    config.apply_overrides({}, "defaults")


# ------------------------------------------------------------------ fakes
class FakeContainer:
    """Just enough of azure.cosmos ContainerProxy."""

    def __init__(self, items=None, doc=None):
        self.items, self.doc = items or [], doc

    def query_items(self, query, parameters, partition_key):
        return [i for i in self.items if i["case_id"] == partition_key]

    def read_item(self, item, partition_key):
        from azure.cosmos.exceptions import CosmosResourceNotFoundError
        if self.doc is None:
            raise CosmosResourceNotFoundError(message="not found")
        return self.doc


def cosmos_items():
    out = []
    for p in sorted(SAMPLES.glob("*/*.json")):
        d = json.loads(p.read_text())
        out.append({"id": d["document_id"], "_rid": "x", "_etag": "y", "_ts": 1, **d})
    return out


class FakeChat:
    """Stands in for AzureAIOpenAIApiChatModel: returns a scripted answer per structured-output schema."""

    def __init__(self, answers=None, fail=False):
        self.answers, self.fail, self.calls = answers or {}, fail, []

    def with_structured_output(self, schema):
        chat = self

        class _Runnable:
            def invoke(self, messages, config=None):
                chat.calls.append(schema.__name__)
                if chat.fail:
                    raise RuntimeError("model unavailable")
                if schema.__name__ in chat.answers:
                    return chat.answers[schema.__name__]
                return schema.model_validate({"summary": ""} if schema is CsrSummary else {})
        return _Runnable()


def reasoner(**answers):
    return AzureOpenAIReasoner(AzureOpenAISettings(reasoning_model="test"), chat_model=FakeChat(answers))


# ------------------------------------------------------------------ configuration
def test_rules_override_revert_and_reject_typos():
    assert config.apply_overrides({"max_retries": 1, "stp_min_field_confidence": 0.9}) == \
        ["STP_MIN_FIELD_CONFIDENCE", "MAX_RETRIES"]
    assert config.MAX_RETRIES == 1
    config.apply_overrides({})
    assert config.MAX_RETRIES == 3 and config.STP_MIN_FIELD_CONFIDENCE == 0.95
    with pytest.raises(Exception):
        config.apply_overrides({"max_retrys": 1})


def test_cosmos_config_store_applies_document_and_survives_missing_one():
    store = CosmosConfigStore(FakeContainer(doc={"id": "r", "version": 7, "rules": {"max_retries": 2}}), "r")
    assert store.load() == ["MAX_RETRIES"] and config.MAX_RETRIES == 2
    assert config.ACTIVE_SOURCE == "cosmos:r@v7"
    CosmosConfigStore(FakeContainer(doc=None), "r").load()
    assert config.MAX_RETRIES == 3


def test_settings_check_reports_missing_azure_values():
    s = Settings(input_source="cosmos", llm="azure", openai=AzureOpenAISettings(
        project_endpoint="", endpoint="", api_key="", reasoning_model=""))
    problems = " ".join(s.check())
    assert "COSMOSDB_ENDPOINT" in problems and "FOUNDRY_PROJECT_ENDPOINT" in problems
    assert "FNOL_REASONING_MODEL" in problems


def test_foundry_chat_model_is_built_from_the_langchain_azure_sdk():
    m = build_chat_model(AzureOpenAISettings(project_endpoint="", endpoint="https://r.services.ai.azure.com/openai/v1",
                                             api_key="k", reasoning_model="gpt-4.1"))
    assert type(m).__name__ == "AzureAIOpenAIApiChatModel" and m.model_name == "gpt-4.1"


# ------------------------------------------------------------------ Cosmos input
def test_cosmos_input_source_strips_system_fields_and_runs_a_case():
    src = CosmosInputSource(FakeContainer(items=cosmos_items()))
    docs = src.load_case("EM-1001")
    assert len(docs) == 4 and "_rid" not in docs[0] and "id" not in docs[0]
    with pytest.raises(LookupError):
        src.load_case("EM-404")
    out = Orchestrator(src, build_clients("mock")).run_case("EM-1001")
    assert out.claims[0].status == "CLAIM_CREATED"


def test_missing_case_goes_to_manual_review_not_a_crash():
    out = Orchestrator(CosmosInputSource(FakeContainer(items=[])), build_clients("mock")).run_case("EM-404")
    assert out.status == "MANUAL_REVIEW_REJECTED"


# ------------------------------------------------------------------ placeholders + failure handling
def test_placeholder_integrations_park_the_case_with_reasons():
    out = default_orchestrator(SAMPLES, clients=build_clients("placeholder")).run_case("case_01_auto_stp")
    slot = out.claims[0]
    assert out.status == "PARKED" and slot.status == "PARKED" and slot.verdict == "SYSTEM_UNAVAILABLE"
    assert "Policy API integration not implemented" in slot.reasons[0]


def test_one_api_not_ready_sends_the_claim_to_a_csr():
    c = build_clients("mock")
    c = Clients(PolicyAPIPlaceholder(), c.claims, c.customer, c.guidewire, c.fnol_express)
    out = default_orchestrator(SAMPLES, clients=c).run_case("case_01_auto_stp")
    assert out.claims[0].status == "AWAITING_CSR" and out.claims[0].verdict == "SYSTEM_UNAVAILABLE"


def test_resume_of_unknown_claim_is_rejected():
    orch = default_orchestrator(SAMPLES)
    orch.run_case("case_03_auto_conflict")
    with pytest.raises(UnknownClaim):
        orch.csr_resubmit("EM-1003-GL", {})
    with pytest.raises(UnknownClaim):
        orch.csr_close("EM-9999-AUTO", "x")


# ------------------------------------------------------------------ Azure OpenAI reasoning
def test_text_triage_with_a_real_quote_forces_a_high_priority_csr_draft():
    r = reasoner(TriageAnalysis=TriageAnalysis(signals=[TriageSignal(
        flag="injury_indicator", evidence_quote="driver hurt", document_id="EM-1001-D01")]),
        CsrSummary=CsrSummary(summary="Check the driver's injury before creating the claim."))
    # the sample text does not say "driver hurt", so this finding must be discarded ...
    out = default_orchestrator(SAMPLES, reasoner=r).run_case("case_01_auto_stp")
    assert out.claims[0].status == "CLAIM_CREATED"
    # ... while a quote that is really in the documents is kept
    mock.reset()
    desc = json.loads((SAMPLES / "case_01_auto_stp/EM-1001-D01.json").read_text())["extraction"]["fields"]["loss_description"]["value"]
    r = reasoner(TriageAnalysis=TriageAnalysis(signals=[TriageSignal(flag="injury_indicator", evidence_quote=desc[:20])]),
                 CsrSummary=CsrSummary(summary="Check the injury."))
    out = default_orchestrator(SAMPLES, reasoner=r).run_case("case_01_auto_stp")
    assert out.claims[0].status == "AWAITING_CSR" and out.claims[0].summary == "Check the injury."
    draft = next(iter(mock.DRAFTS.values()))
    assert draft["priority"] == "HIGH" and draft["summary"] == "Check the injury."
    assert any("text analysis: injury_indicator" in x for x in draft["reasons"])


def test_tie_break_on_a_minimum_attribute_is_only_a_recommendation():
    r = reasoner(TieBreakChoice=TieBreakChoice(candidate_index=0, confidence=0.93, justification="ACORD is signed"))
    out = default_orchestrator(SAMPLES, reasoner=r).run_case("case_03_auto_conflict")
    assert out.claims[0].status == "AWAITING_CSR"                     # never auto-applied
    draft = next(iter(mock.DRAFTS.values()))
    assert draft["recommendations"][0]["field"] == "date_of_loss"


def test_llm_failure_falls_back_to_rules():
    r = AzureOpenAIReasoner(AzureOpenAISettings(reasoning_model="t"), chat_model=FakeChat(fail=True))
    out = default_orchestrator(SAMPLES, reasoner=r).run_case("case_01_auto_stp")
    assert out.claims[0].status == "CLAIM_CREATED"


# ------------------------------------------------------------------ App Service API
def test_api_run_callback_and_state():
    app = create_app(orchestrator=default_orchestrator(SAMPLES), settings=Settings())
    with TestClient(app) as http:
        assert http.get("/health").json()["status"] == "ok"
        run = http.post("/cases/case_03_auto_conflict/run").json()
        assert run["claims"][0]["status"] == "AWAITING_CSR"
        assert http.get("/cases/EM-1003").json()["waiting_for_csr"] is True
        assert http.post("/fnol-express/callback", json={"claim_key": "EM-1003-GL", "action": "close"}).status_code == 409
        done = http.post("/fnol-express/callback", json={
            "claim_key": "EM-1003-AUTO", "action": "resubmit", "overrides": {"date_of_loss": "2026-12-02"}}).json()
        assert done["claims"][0]["status"] == "CLAIM_CREATED"
        assert http.get("/cases/EM-404").status_code == 404
