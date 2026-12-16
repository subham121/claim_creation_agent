"""Entry points around the orchestration graph: one checkpoint thread per email (thread_id = case id)."""
from __future__ import annotations

import sqlite3
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Optional

from langgraph.checkpoint.memory import InMemorySaver
from langgraph.types import Command

from .graphs.orchestration import build_orchestration_graph
from .ingest import FolderSource, InputSource
from .integrations.clients import Clients, make_http
from .llm import TieBreaker
from .models import GoldenClaim


def local_clients() -> Clients:
    """Dummy endpoints served in-process (no network)."""
    from fastapi.testclient import TestClient
    from .mock_services.app import app
    return Clients.from_http(TestClient(app, base_url="http://mock.local"))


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


@dataclass
class CaseOutcome:
    case_id: str
    status: str
    claims: list[ClaimOutcome]
    waiting_for_csr: bool
    history: list[str] = field(default_factory=list)


class Orchestrator:
    def __init__(self, source: InputSource, clients: Clients | None = None, checkpointer=None,
                 tie_breaker: TieBreaker | None = None):
        self.source = source
        self.graph = build_orchestration_graph(source, clients or Clients.from_http(make_http()),
                                               checkpointer or InMemorySaver(), tie_breaker)

    @staticmethod
    def _cfg(case_id: str) -> dict:
        return {"configurable": {"thread_id": case_id}}

    @staticmethod
    def _outcome(result: dict[str, Any]) -> CaseOutcome:
        claims = [ClaimOutcome(s["claim_key"], s["status"], s.get("claim_number"), s.get("draft_id"),
                               s.get("retries", 0))
                  for _, s in sorted(result.get("claims", {}).items())]
        waiting = bool(result.get("__interrupt__"))
        return CaseOutcome(case_id=result.get("case_id", "?"),
                           status="WAITING_FOR_CSR" if waiting else result.get("status", "?"),
                           claims=claims, waiting_for_csr=waiting, history=result.get("history", []))

    def run_case(self, case_ref: str) -> CaseOutcome:
        """Request = the collection of extraction JSONs of one email."""
        case_id = self.source.load_case(case_ref)[0]["case_id"]
        return self._outcome(self.graph.invoke({"case_ref": case_ref, "history": []}, self._cfg(case_id)))

    def run_reconciled(self, golden: GoldenClaim) -> CaseOutcome:
        """Request = an already reconciled golden JSON (orchestrator skips reconciliation)."""
        slot = {"claim_key": golden.claim_key, "lob": golden.lob, "golden": golden.model_dump(),
                "status": "NEW", "retries": 0}
        state = {"case_ref": golden.case_id, "case_id": golden.case_id, "reconciled": True,
                 "claims": {golden.lob: slot}, "history": []}
        return self._outcome(self.graph.invoke(state, self._cfg(golden.case_id)))

    def csr_resubmit(self, claim_key: str, overrides: dict, csr_user: str = "csr") -> CaseOutcome:
        """FNOL Express callback: CSR corrected the draft and resubmitted it."""
        event = {"claim_key": claim_key, "action": "resubmit", "overrides": overrides, "csr_user": csr_user}
        return self._outcome(self.graph.invoke(Command(resume=event), self._cfg(claim_key.rsplit("-", 1)[0])))

    def csr_close(self, claim_key: str, reason: str) -> CaseOutcome:
        event = {"claim_key": claim_key, "action": "close", "reason": reason}
        return self._outcome(self.graph.invoke(Command(resume=event), self._cfg(claim_key.rsplit("-", 1)[0])))


def default_orchestrator(samples_root: str | Path, checkpoint_db: str | Path | None = None) -> Orchestrator:
    cp = sqlite_checkpointer(checkpoint_db) if checkpoint_db else InMemorySaver()
    return Orchestrator(FolderSource(samples_root), local_clients(), cp)
