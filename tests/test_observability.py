"""Logger and auditor helpers (fnol_agent.observability)."""
from __future__ import annotations

import io
import json
import logging
from pathlib import Path

import httpx
from fastapi.testclient import TestClient

from fnol_agent import config
from fnol_agent.api import create_app
from fnol_agent.integrations.clients import GuidewireClient
from fnol_agent.observability import (Auditor, InMemoryAuditSink, PayloadPolicy, configure_logging, log_node,
                                      log_step, run_context)
from fnol_agent.observability.logger import diff_state
from fnol_agent.orchestrator import Orchestrator, default_orchestrator
from fnol_agent.ingest import FolderSource
from fnol_agent.integrations.clients import build_clients
from fnol_agent.settings import Settings

SAMPLES = Path(__file__).resolve().parents[1] / "samples"


def _orch(sink=None):
    return Orchestrator(FolderSource(SAMPLES), build_clients("mock"), auditor=Auditor(sink or InMemoryAuditSink()))


# ------------------------------------------------------------------ auditor
def test_run_records_agents_tools_and_api_calls():
    orch = _orch()
    out = orch.run_case("case_02_auto_gl_mixed")
    events = orch.audit("EM-1002", out.run_id)
    run = next(e for e in events if e["type"] == "run")
    assert run["name"] == "run_case" and run["outcome"] == "WAITING_FOR_CSR"
    s = run["summary"]
    assert s["path"][:3] == ["receive", "orchestrator", "reconciliation_agent"]
    assert s["agents"]["validation_agent"]["runs"] == 4 and s["agents"]["enrichment_agent"]["runs"] == 2
    assert s["agents"]["wait_for_csr"]["interrupted"] == 1            # paused for a CSR, not an error
    assert s["api"]["POST /kong/guidewire/v1/claims"]["calls"] == 1
    assert s["tools"]["policy.get"]["calls"] >= 2

    node = next(e for e in events if e["type"] == "node" and e["name"] == "enrichment_agent"
                and e["claim_key"] == "EM-1002-AUTO")
    assert node["claim_key"] == "EM-1002-AUTO" and node["duration_ms"] >= 0
    assert node["input"]["claim"]["status"] == "VALIDATION_FAILED"
    assert node["output"]["claims"]["AUTO"]["status"] == "ENRICHED"

    tool = next(e for e in events if e["type"] == "tool" and e["name"] == "customer_data.lookup")
    api = next(e for e in events if e["type"] == "api_call" and e["parent_id"] == tool["id"])
    assert tool["parent_id"] == node["id"] and api["agent"] == "enrichment_agent"
    assert api["http"]["status_code"] == 200 and api["http"]["response_body"]["insured_phone"]


def test_resume_is_a_new_run_with_its_own_summary():
    orch = _orch()
    orch.run_case("case_03_auto_conflict")
    out = orch.csr_resubmit("EM-1003-AUTO", {"date_of_loss": "2026-12-02"})
    runs = orch.audit("EM-1003", types=["run"])
    assert [r["name"] for r in runs] == ["run_case", "csr_resubmit"]
    assert runs[1]["run_id"] == out.run_id and runs[1]["claims"] == {"EM-1003-AUTO": "CLAIM_CREATED"}
    assert runs[1]["summary"]["path"][0] == "wait_for_csr"


def test_http_retries_are_counted():
    calls = {"n": 0}

    def handler(request: httpx.Request):
        if request.method == "GET":
            return httpx.Response(200, json={"matches": []})
        calls["n"] += 1
        return httpx.Response(503) if calls["n"] == 1 else httpx.Response(201, json={"claim_number": "C-1"})

    sink = InMemoryAuditSink()
    auditor = Auditor(sink)
    http = auditor.instrument_httpx(httpx.Client(transport=httpx.MockTransport(handler), base_url="http://gw"))
    gw = auditor.instrument(GuidewireClient(http), "guidewire")
    with auditor.run("C-9", "test"):
        assert gw.create_claim("k1", {"external_ref": "C-9-AUTO"})["claim_number"] == "C-1"
    posts = [e for e in sink.events if e["type"] == "api_call" and e["http"]["method"] == "POST"]
    assert [p["retry_count"] for p in posts] == [0, 1] and posts[0]["status"] == "error"
    retry = next(e for e in sink.events if e["type"] == "retry")
    assert retry["attempt"] == 2 and "503" in retry["reason"]
    tool = next(e for e in sink.events if e["type"] == "tool")
    assert tool["retry_count"] >= 1
    assert next(e for e in sink.events if e["type"] == "run")["summary"]["retries"]["noted"] == 1


def test_llm_calls_record_model_tokens_and_latency():
    from langchain_core.language_models.fake_chat_models import GenericFakeChatModel
    from langchain_core.messages import AIMessage

    sink = InMemoryAuditSink()
    auditor = Auditor(sink)
    model = GenericFakeChatModel(messages=iter([AIMessage(
        content="injury_indicator", usage_metadata={"input_tokens": 120, "output_tokens": 8, "total_tokens": 128})]))
    with auditor.run("C-1", "test"), auditor.span("node", "reconciliation_agent"):
        model.invoke("any injuries?", config={"callbacks": [auditor.callback_handler()], "run_name": "TriageAnalysis"})
    llm = next(e for e in sink.events if e["type"] == "llm_call")
    assert llm["tokens"] == {"input": 120, "output": 8, "total": 128} and llm["agent"] == "reconciliation_agent"
    assert llm["name"] == "TriageAnalysis" and llm["output"] == "injury_indicator"
    summary = next(e for e in sink.events if e["type"] == "run")["summary"]["llm"]
    assert summary["total_tokens"] == 128


def test_payloads_are_masked_capped_or_dropped():
    p = PayloadPolicy(max_chars=200)
    cleaned = p.clean({"Authorization": "Bearer x", "body": {"api_key": "k", "name": "A"}})
    assert cleaned == {"Authorization": "***", "body": {"api_key": "***", "name": "A"}}
    assert p.clean({"x": "y" * 500})["truncated"] is True
    assert PayloadPolicy(capture_payloads=False).clean({"name": "A"}) is None


def test_audit_store_outage_does_not_stop_the_workflow():
    class Broken:
        def write(self, events): raise RuntimeError("cosmos down")
        def query(self, *a, **k): return []
    out = _orch(Broken()).run_case("case_06_low_confidence")      # finishes normally, audit lost
    assert out.status == "COMPLETED" and out.claims[0].status == "CLAIM_CREATED"


def test_cosmos_audit_sink_round_trip():
    from fnol_agent.azure_cosmos import CosmosAuditSink

    class Container:
        def __init__(self): self.items = {}
        def upsert_item(self, item): self.items[item["id"]] = {**item, "_ts": 1}
        def query_items(self, query, parameters, partition_key):
            p = {x["name"]: x["value"] for x in parameters}
            return [i for i in self.items.values() if i["case_id"] == partition_key
                    and ("@r" not in p or i["run_id"] == p["@r"]) and ("@t" not in p or i["type"] in p["@t"])]

    sink = CosmosAuditSink(Container())
    out = _orch(sink).run_case("case_06_low_confidence")
    runs = sink.query("EM-1006", types=["run"])
    assert len(runs) == 1 and runs[0]["run_id"] == out.run_id and "_ts" not in runs[0]
    assert len(sink.query("EM-1006", run_id=out.run_id)) > 10


def test_api_exposes_audit_events_and_run_summaries():
    app = create_app(orchestrator=default_orchestrator(SAMPLES), settings=Settings())
    with TestClient(app) as http:
        run_id = http.post("/cases/case_01_auto_stp/run").json()["run_id"]
        runs = http.get("/cases/EM-1001/audit/runs").json()
        assert runs[0]["run_id"] == run_id and runs[0]["summary"]["agents"]["validation_agent"]["runs"] == 1
        nodes = http.get("/cases/EM-1001/audit", params={"run_id": run_id, "type": "node"}).json()
        assert {e["type"] for e in nodes} == {"node"} and nodes[0]["name"] == "receive"


# ------------------------------------------------------------------ logger
def _capture(fmt="json", level="DEBUG"):
    buf = io.StringIO()
    configure_logging(level, fmt, stream=buf)
    return buf


def test_logs_show_the_graph_flow_with_run_context():
    buf = _capture()
    try:
        default_orchestrator(SAMPLES).run_case("case_03_auto_conflict")
    finally:
        configure_logging("WARNING", "text")
    lines = [json.loads(l) for l in buf.getvalue().splitlines() if l.startswith("{")]
    flow = [l for l in lines if l["logger"] == "workflow"]
    run_ids = {l.get("run_id") for l in flow}
    assert len(run_ids) == 1 and None not in run_ids and all(l["case_id"] == "EM-1003" for l in flow)
    msgs = [l["msg"] for l in flow]
    assert msgs[0] == "RUN START run_case" and msgs[-1].startswith("RUN END run_case")
    assert "NODE START #1 receive" in msgs
    assert any(m.startswith("ROUTE orchestrator -> validation_agent") for m in msgs)
    assert "STATE claims.AUTO.status: NEW -> VALIDATION_FAILED" in msgs
    assert any(m.startswith("NODE END #9 wait_for_csr interrupted") for m in msgs)
    assert any(m.startswith("STEP END helper") and l["node"] == "validation_agent"
               for m, l in zip(msgs, flow))                       # helpers nest under their node
    end = flow[-1]["data"]
    assert [p["node"] for p in end["path"]][:2] == ["receive", "orchestrator"] and end["steps"] == 9


def test_state_diff_and_step_decorator():
    before = {"claims": {"AUTO": {"status": "NEW", "golden": {"version": 1, "fields": {"a": 1}}}}, "history": ["x"]}
    patch = {"claims": {"AUTO": {"status": "ENRICHED", "golden": {"version": 2, "fields": {"a": 2}}}},
             "history": ["y"]}
    changes = {c["path"]: c["after"] for c in diff_state(before, patch)}
    assert changes == {"claims.AUTO.status": "ENRICHED", "claims.AUTO.golden": "changed: fields, version",
                       "history": "+1 items"}

    buf = _capture("text")
    try:
        @log_step(kind="tool")
        def add(a, b):
            return a + b

        with run_context(case_id="C-1", entry="test"):
            node = log_node("adder", lambda s: {"total": add(s["x"], 2), "next": "finish"})
            assert node({"x": 1}) == {"total": 3, "next": "finish"}
    finally:
        configure_logging("WARNING", "text")
    text = buf.getvalue()
    for expected in ("RUN START test", "NODE START #1 adder", "STEP END tool", "STATE total: None -> 3",
                     "ROUTE adder -> finish", "RUN END test ok"):
        assert expected in text, expected
    logging.getLogger().handlers.clear()


def test_pipeline_events_reach_logs_and_audit(monkeypatch):
    """Intake lifecycle, routing decisions, the loop guard and breaker changes are logged and audited."""
    import io
    from fnol_agent.integrations.clients import UpstreamError
    from fnol_agent.integrations.resilience import Breakers
    from fnol_agent.intake import InMemoryRequestQueue, IntakeService
    from fnol_agent.observability import configure_logging

    buf = io.StringIO()
    configure_logging("INFO", "json", buf)
    sink = InMemoryAuditSink()
    orch = Orchestrator(FolderSource(SAMPLES), build_clients("mock"), auditor=Auditor(sink))
    svc = IntakeService(InMemoryRequestQueue(), orch)
    svc.submit({"transaction_id": "TX-LOG", "case_id": "EM-1002", "case_ref": "case_02_auto_gl_mixed"})
    svc.drain()
    events = sink.query("EM-1002")
    req = [e["name"] for e in events if e["type"] == "request"]
    assert req == ["READY", "IN_PROGRESS", "WAITING"]
    run = next(e for e in events if e["type"] == "run")
    assert run["transaction_id"] == "TX-LOG"
    assert run["summary"]["decisions"][:2] == ["reconciliation_agent", "validation_agent [EM-1002-AUTO]"]
    assert run["summary"]["loop"]["EM-1002-GL"][-1]["decision"] == "stop"
    lines = [json.loads(l) for l in buf.getvalue().splitlines()]
    assert any(l["msg"].startswith("LOOP GUARD [GL] stop: NOT_RETRYABLE") for l in lines)
    assert any(l["msg"].startswith("REQUEST TX-LOG WAITING") and l.get("transaction_id") == "TX-LOG"
               for l in lines)

    monkeypatch.setattr(config, "BREAKER_FAILURE_THRESHOLD", 1)

    class Down:
        def get(self, pn):
            raise UpstreamError("503")
    api = Breakers().wrap(Down(), "policy")
    with Auditor(sink).run("EM-BRK", "probe"):
        for _ in range(2):
            try:
                api.get("x")
            except UpstreamError:
                pass
    brk = [e for e in sink.query("EM-BRK") if e["type"] == "circuit_breaker"]
    configure_logging("INFO", "text")
    assert [(e["name"], e["api"]) for e in brk] == [("opened", "policy"), ("rejected", "policy")]
    assert any("CIRCUIT policy opened" in l for l in buf.getvalue().splitlines())
