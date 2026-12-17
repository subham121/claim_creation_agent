"""Web API for Azure App Service (Linux, Python 3.11).

Startup command (App Service > Configuration > General settings):

    gunicorn -k uvicorn.workers.UvicornWorker -w 2 -b 0.0.0.0:8000 --timeout 300 fnol_agent.api:app

Endpoints
    GET  /health                       liveness + which modes / rules are active (no secrets)
    POST /requests                     submit a request (transaction id + case id); schema-checked, queued READY
    GET  /requests/{transaction_id}    a request's status, reason and result
    GET  /requests?status=READY        the queue, oldest first
    POST /requests/process-next        work the oldest READY request (for a timer trigger; or FNOL_WORKER=on)
    POST /cases/{case_id}/run          run the workflow for one email's extraction JSONs (from Cosmos DB)
    GET  /cases/{case_id}              current checkpointed state of a case
    POST /cases/reconciled             run from an already reconciled golden claim (skips reconciliation)
    GET  /cases/{case_id}/claims       every stored version of the case's reconciled JSON, with status
    GET  /claims/{claim_key}           latest reconciled JSON of one claim (case_id-LOB), with status
    GET  /cases/{case_id}/audit        audit events of a case (?run_id=..&type=node&type=llm_call...)
    GET  /cases/{case_id}/audit/runs   one summary per run: time per agent, tokens, API calls, retries
    POST /fnol-express/callback        CSR resubmit / close from FNOL Express (resumes the paused case)
    POST /admin/config/reload          re-read the business rules from Cosmos DB

Authentication: turn on App Service Authentication (Entra ID) in front of the app, and give the callers
(the ACU "case ready" trigger and FNOL Express) app-role tokens. Not handled in code here.
"""
from __future__ import annotations

import logging
import threading
from contextlib import asynccontextmanager
from dataclasses import asdict
from typing import Any, Literal, Optional

from fastapi import FastAPI, HTTPException, Query, Response
from pydantic import BaseModel, Field, ValidationError

from . import config
from .models import GoldenClaim
from .intake import IntakeRequest, RequestStatus
from .orchestrator import Orchestrator, UnknownClaim, build_intake, build_orchestrator
from .observability import configure_logging
from .settings import Settings

log = logging.getLogger("fnol_agent.api")


class CsrCallback(BaseModel):
    claim_key: str = Field(examples=["EM-1003-AUTO"])
    action: Literal["resubmit", "close"]
    overrides: dict[str, Any] = {}
    csr_user: str = "csr"
    reason: Optional[str] = None


def create_app(orchestrator: Orchestrator | None = None, settings: Settings | None = None,
               intake=None) -> FastAPI:
    state: dict[str, Any] = {"settings": settings or Settings(), "orch": orchestrator, "intake": intake}
    configure_logging(state["settings"].log_level, state["settings"].log_format)
    stop = threading.Event()

    def worker_loop():
        while not stop.is_set():
            try:
                if state["intake"].process_next() is None:
                    stop.wait(state["settings"].worker_poll_seconds)
            except Exception:                                        # keep the worker alive
                log.exception("queue worker error")
                stop.wait(state["settings"].worker_poll_seconds)

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        if state["orch"] is None:
            state["orch"] = build_orchestrator(state["settings"])      # fails fast on bad configuration
        if state["intake"] is None:
            state["intake"] = build_intake(state["orch"], state["settings"])
        worker = None
        if state["settings"].worker == "on":
            worker = threading.Thread(target=worker_loop, name="fnol-queue-worker", daemon=True)
            worker.start()
        log.info("fnol_agent ready; rules from %s; queue worker %s", config.ACTIVE_SOURCE, state["settings"].worker)
        yield
        stop.set()
        if worker:
            worker.join(timeout=10)

    app = FastAPI(title="FNOL agentic workflow", version="0.2.0", lifespan=lifespan)

    def orch() -> Orchestrator:
        return state["orch"]

    @app.get("/health")
    def health():
        s: Settings = state["settings"]
        return {"status": "ok", "input_source": s.input_source, "checkpointer": s.checkpointer,
                "claim_store": s.claim_store, "audit_sink": s.audit_sink, "request_queue": s.request_queue,
                "worker": s.worker, "circuit_breakers": orch().breakers.status(),
                "config_source": config.ACTIVE_SOURCE, "llm": s.llm,
                "llm_model": s.openai.reasoning_model or None, "integrations": s.integrations}

    # ---- intake --------------------------------------------------------------
    @app.post("/requests", status_code=202)
    def submit_request(body: dict[str, Any], response: Response):
        try:
            rec, created = state["intake"].submit(body)
        except ValidationError as e:
            raise HTTPException(422, e.errors(include_url=False, include_context=False))
        if not created:
            response.status_code = 200                               # same transaction id: idempotent
        return rec.model_dump(mode="json")

    @app.get("/requests/{transaction_id}")
    def get_request(transaction_id: str):
        rec = state["intake"].queue.get(transaction_id)
        if rec is None:
            raise HTTPException(404, f"request {transaction_id} not found")
        return rec.model_dump(mode="json")

    @app.get("/requests")
    def list_requests(status: Optional[RequestStatus] = None, limit: int = 100):
        return [r.model_dump(mode="json") for r in state["intake"].queue.list(status, limit)]

    @app.post("/requests/process-next")
    def process_next():
        rec = state["intake"].process_next()
        return rec.model_dump(mode="json") if rec else {"status": "EMPTY"}

    @app.post("/cases/{case_id}/run")
    def run_case(case_id: str):
        return asdict(orch().run_case(case_id))

    @app.get("/cases/{case_id}")
    def get_case(case_id: str):
        out = orch().state(case_id)
        if out is None:
            raise HTTPException(404, f"case {case_id} not found")
        return asdict(out)

    @app.get("/cases/{case_id}/claims")
    def case_claims(case_id: str):
        return orch().claims.for_case(case_id)

    @app.get("/claims/{claim_key}")
    def latest_claim(claim_key: str):
        rec = orch().claims.latest(claim_key)
        if rec is None:
            raise HTTPException(404, f"no reconciled claim stored for {claim_key}")
        return rec

    @app.get("/cases/{case_id}/audit")
    def case_audit(case_id: str, run_id: Optional[str] = None, type: Optional[list[str]] = Query(None)):
        return orch().audit(case_id, run_id, type)

    @app.get("/cases/{case_id}/audit/runs")
    def case_audit_runs(case_id: str):
        return orch().audit(case_id, types=["run"])

    @app.post("/cases/reconciled")
    def run_reconciled(golden: GoldenClaim):
        return asdict(orch().run_reconciled(golden))

    @app.post("/fnol-express/callback")
    def csr_callback(cb: CsrCallback):
        try:
            if cb.action == "resubmit":
                out = orch().csr_resubmit(cb.claim_key, cb.overrides, cb.csr_user)
            else:
                out = orch().csr_close(cb.claim_key, cb.reason or "closed by CSR")
        except UnknownClaim as e:
            raise HTTPException(409, str(e))
        state["intake"].on_case_outcome(out)                        # move the waiting request on
        return asdict(out)

    @app.post("/admin/config/reload")
    def reload_config():
        s: Settings = state["settings"]
        if s.config_source != "cosmos":
            raise HTTPException(400, "FNOL_CONFIG_SOURCE is not 'cosmos'")
        from .azure_cosmos import CosmosConfigStore
        changed = CosmosConfigStore.from_settings(s.cosmos).load()
        return {"source": config.ACTIVE_SOURCE, "overridden": changed}

    return app


app = create_app()
