"""Entry points around the orchestration graph: one checkpoint thread per email (thread_id = case id).

`build_orchestrator(Settings())` wires everything from environment settings (used by the App Service
web app in api.py): Cosmos DB input and checkpoints, Cosmos DB business rules, Foundry/Azure OpenAI
reasoning, and placeholder or mock integrations. `default_orchestrator` is the offline wiring used by
the CLI demo and the tests.
"""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

from .claim_store import ClaimStore, InMemoryClaimStore, NullClaimStore
from .observability import Auditor, InMemoryAuditSink, NullAuditSink, PayloadPolicy, get_logger, run_context
from .graphs.orchestration import build_orchestration_graph
from .ingest import FolderSource, InputSource
from .integrations.clients import Clients, build_clients
from .integrations.resilience import Breakers

BREAKERS = Breakers()          # process-wide: protects every case this worker handles
from .llm import Reasoner, build_reasoner
from .models import GoldenClaim, split_claim_key
from .state import new_slot
from .settings import Settings


class UnknownClaim(ValueError):
    """A CSR callback named a claim that is not waiting for a CSR."""


def local_clients() -> Clients:
    """Dummy endpoints served in-process (no network), or the mock server at FNOL_API_BASE if set."""
    return build_clients("mock")


def sqlite_checkpointer(path: str | Path):
    from langgraph.checkpoint.sqlite import SqliteSaver
    return SqliteSaver(sqlite3.connect(str(path), check_same_thread=False))


@dataclass
class ClaimOutcome:
    claim_key: str
    status: str
    claim_number: Optional[str] = None
    draft_id: Optional[str] = None
    retries: int = 0
    verdict: Optional[str] = None
    reasons: list[str] = field(default_factory=list)
    summary: Optional[str] = None


@dataclass
class CaseOutcome:
    case_id: str
    status: str
    claims: list[ClaimOutcome]
    waiting_for_csr: bool
    history: list[str] = field(default_factory=list)
    run_id: Optional[str] = None


class Orchestrator:
    def __init__(self, source: InputSource, clients: Clients | None = None, checkpointer=None,
                 tie_breaker: Reasoner | None = None, claim_store: ClaimStore | None = None,
                 auditor: Auditor | None = None, breakers: Breakers | None = None):
        self.source = source
        self.claims = claim_store if claim_store is not None else InMemoryClaimStore()
        self.auditor = auditor or Auditor(InMemoryAuditSink())
        if hasattr(tie_breaker, "add_callbacks"):                  # model calls -> llm_call audit events
            tie_breaker.add_callbacks(self.auditor.callback_handler())
        self.breakers = breakers or BREAKERS
        clients = (clients or build_clients("mock")).guarded(self.breakers).audited(self.auditor)
        self.graph = build_orchestration_graph(source, clients, checkpointer or InMemorySaver(), tie_breaker,
                                               self.claims, self.auditor)

    def _invoke(self, entry: str, case_id: str, payload: Any, **context: Any) -> CaseOutcome:
        """One graph invocation inside a logged run and an audited run (same run_id)."""
        context = {k: v for k, v in context.items() if v}
        with run_context(entry=entry, case_id=case_id, **context) as run_id, \
                self.auditor.run(case_id, entry, run_id=run_id, **context):
            out = self._outcome(self.graph.invoke(payload, self._cfg(case_id)))
            out.run_id = run_id
            get_logger().info(f"OUTCOME {out.status}: " + ", ".join(f"{c.claim_key}={c.status}" for c in out.claims))
            self.auditor.annotate_run(outcome=out.status,
                                      claims={c.claim_key: c.status for c in out.claims})
            return out

    def audit(self, case_id: str, run_id: Optional[str] = None, types: Optional[list[str]] = None) -> list[dict]:
        return self.auditor.sink.query(case_id, run_id, types)

    @staticmethod
    def _cfg(case_id: str) -> dict:
        return {"configurable": {"thread_id": case_id}}

    @staticmethod
    def _outcome(result: dict[str, Any]) -> CaseOutcome:
        claims = [ClaimOutcome(s["claim_key"], s["status"], s.get("claim_number"), s.get("draft_id"),
                               s.get("retries", 0), s.get("verdict"), s.get("reasons", []), s.get("summary"))
                  for _, s in sorted(result.get("claims", {}).items())]
        waiting = bool(result.get("__interrupt__"))
        return CaseOutcome(case_id=result.get("case_id", "?"),
                           status="WAITING_FOR_CSR" if waiting else result.get("status", "?"),
                           claims=claims, waiting_for_csr=waiting, history=result.get("history", []))

    def resolve_case_id(self, case_ref: str) -> str:
        try:
            return self.source.load_case(case_ref)[0]["case_id"]
        except (LookupError, KeyError, OSError):
            return str(case_ref)

    def run_case(self, case_ref: str, transaction_id: Optional[str] = None,
                 received_at: Optional[str] = None) -> CaseOutcome:
        """Request = the collection of extraction JSONs of one email (folder path or Cosmos case_id).
        If the reconciled_claims container already holds golden JSONs for the case they are used instead.
        Claim creation is idempotent, so re-running a case never creates a second claim."""
        case_id = self.resolve_case_id(case_ref)
        request = {"transaction_id": transaction_id, "case_id": case_id, "case_ref": case_ref,
                   "received_at": received_at}
        return self._invoke("run_case", case_id, transaction_id=transaction_id,
                            payload={"case_ref": case_ref, "case_id": case_id, "request": request,
                                     "history": []})

    def state(self, case_id: str) -> Optional[CaseOutcome]:
        """Current checkpointed state of a case, or None if it was never run."""
        snap = self.graph.get_state(self._cfg(case_id))
        if not snap or not snap.values:
            return None
        out = self._outcome({**snap.values, "__interrupt__": snap.interrupts})
        return out

    def _require_waiting(self, claim_key: str) -> str:
        try:
            case_id, key = split_claim_key(claim_key)
        except ValueError:
            raise UnknownClaim(f"{claim_key} is not a claim key")
        snap = self.graph.get_state(self._cfg(case_id))
        slot = (snap.values.get("claims", {}).get(key) if snap and snap.values else None)
        if not slot or slot.get("status") != "AWAITING_CSR" or not snap.interrupts:
            raise UnknownClaim(f"{claim_key} is not waiting for a CSR")
        return case_id

    def run_reconciled(self, golden: GoldenClaim) -> CaseOutcome:
        """Request = an already reconciled golden JSON (orchestrator skips reconciliation)."""
        slot = new_slot(golden.model_dump(), golden.claim_key, golden.lob, stage="RECEIVED")
        state = {"case_ref": golden.case_id, "case_id": golden.case_id, "reconciled": True,
                 "request": {"case_id": golden.case_id}, "claims": {golden.slot: slot}, "history": []}
        return self._invoke("run_reconciled", golden.case_id, state)

    def csr_resubmit(self, claim_key: str, overrides: dict, csr_user: str = "csr") -> CaseOutcome:
        """FNOL Express callback: CSR corrected the draft and resubmitted it."""
        case_id = self._require_waiting(claim_key)
        event = {"claim_key": claim_key, "action": "resubmit", "overrides": overrides, "csr_user": csr_user}
        return self._invoke("csr_resubmit", case_id, Command(resume=event))

    def csr_close(self, claim_key: str, reason: str) -> CaseOutcome:
        case_id = self._require_waiting(claim_key)
        event = {"claim_key": claim_key, "action": "close", "reason": reason}
        return self._invoke("csr_close", case_id, Command(resume=event))


def default_orchestrator(samples_root: str | Path, checkpoint_db: str | Path | None = None,
                         reasoner: Reasoner | None = None, clients: Clients | None = None) -> Orchestrator:
    """Offline wiring: sample folders, mock services, SQLite or in-memory checkpoints, no LLM."""
    cp = sqlite_checkpointer(checkpoint_db) if checkpoint_db else InMemorySaver()
    return Orchestrator(FolderSource(samples_root), clients or local_clients(), cp, reasoner)


def build_orchestrator(s: Settings | None = None) -> Orchestrator:
    """Wire the orchestrator from environment settings (Azure App Service or local)."""
    s = s or Settings()
    problems = s.check()
    if problems:
        raise RuntimeError("invalid configuration: " + "; ".join(problems))

    client = None
    if "cosmos" in (s.input_source, s.checkpointer, s.config_source, s.claim_store, s.audit_sink,
                    s.request_queue):
        from .azure_cosmos import cosmos_client
        client = cosmos_client(s.cosmos)

    if s.config_source == "cosmos":
        from .azure_cosmos import CosmosConfigStore
        CosmosConfigStore.from_settings(s.cosmos, client).load()

    if s.input_source == "cosmos":
        from .azure_cosmos import CosmosInputSource
        source: InputSource = CosmosInputSource.from_settings(s.cosmos, client)
    else:
        source = FolderSource(s.samples_dir)

    if s.checkpointer == "cosmos":
        from .azure_cosmos import cosmos_checkpointer
        cp = cosmos_checkpointer(s.cosmos)
    elif s.checkpointer == "sqlite":
        cp = sqlite_checkpointer(s.sqlite_path)
    else:
        cp = InMemorySaver()

    if s.claim_store == "cosmos":
        from .azure_cosmos import CosmosClaimStore
        store: ClaimStore = CosmosClaimStore.from_settings(s.cosmos, client)
    elif s.claim_store == "memory":
        store = InMemoryClaimStore()
    else:
        store = NullClaimStore()

    policy = PayloadPolicy(capture_payloads=s.audit_capture_payloads, max_chars=s.audit_max_payload_chars)
    if s.audit_sink == "cosmos":
        from .azure_cosmos import CosmosAuditSink
        sink = CosmosAuditSink.from_settings(s.cosmos, client)
    else:
        sink = InMemoryAuditSink() if s.audit_sink == "memory" else NullAuditSink()
    auditor = Auditor(sink, policy, ttl_seconds=s.audit_ttl_days * 86400 or None)

    return Orchestrator(source, build_clients(s.integrations), cp, build_reasoner(s.llm, s.openai), store,
                        auditor)


def build_intake(orch: Orchestrator, s: Settings | None = None):
    """The intake service (request queue + worker) for an orchestrator, from settings."""
    from .intake import InMemoryRequestQueue, IntakeService
    s = s or Settings()
    if s.request_queue == "cosmos":
        from .azure_cosmos import CosmosRequestQueue
        queue = CosmosRequestQueue.from_settings(s.cosmos)
    else:
        queue = InMemoryRequestQueue()
    return IntakeService(queue, orch)
