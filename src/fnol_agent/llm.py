"""LLM hooks. The workflow is fully deterministic without an LLM; these are optional, bounded helpers.

Plug in Azure OpenAI (via AI Foundry) by implementing TieBreaker.resolve with a structured-output call
that must return the index of one of the given candidates plus a quoted justification.
Never let the model invent a value: it may only choose among the candidates.
"""
from __future__ import annotations

from typing import Optional, Protocol

from .models import Candidate, Conflict, GoldenClaim


class TieBreaker(Protocol):
    def resolve(self, field: str, conflict: Conflict, golden: GoldenClaim) -> Optional[Candidate]: ...


class NoopTieBreaker:
    """Pilot default: conflicts always go to a CSR."""

    def resolve(self, field, conflict, golden):
        return None


class AzureOpenAITieBreaker:  # pragma: no cover - illustrative wiring only
    """Sketch of the production hook (requires langchain-openai and AZURE_OPENAI_* env vars)."""

    def __init__(self, deployment: str):
        from langchain_openai import AzureChatOpenAI          # noqa: WPS433
        from pydantic import BaseModel

        class Choice(BaseModel):
            candidate_index: int | None   # None = cannot decide -> CSR
            justification: str

        self._llm = AzureChatOpenAI(azure_deployment=deployment, temperature=0).with_structured_output(Choice)

    def resolve(self, field, conflict, golden):
        listing = "\n".join(f"[{i}] {c.source} (doc {c.document_id}, conf {c.confidence}): {c.value!r}"
                            for i, c in enumerate(conflict.candidates))
        out = self._llm.invoke(
            "You reconcile insurance FNOL data. Pick the candidate best supported by the evidence, "
            f"or null if unsure. Field: {field}\nCandidates:\n{listing}")
        if out.candidate_index is None or not (0 <= out.candidate_index < len(conflict.candidates)):
            return None
        return conflict.candidates[out.candidate_index]
