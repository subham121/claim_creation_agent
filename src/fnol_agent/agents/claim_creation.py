"""Claim-creation agent (WBS 7.2). Design: docs/PIPELINE_DESIGN.md §6.

Runs only when the orchestrator has a claim whose validation verdict is PASS. It maps the golden claim to
the Guidewire FNOL payload, sends it through the Kong middleware with an idempotency key (the claim key),
and parses the answer. A timeout after Guidewire created the claim is recovered by looking the claim up by
its external reference (GuidewireClient), so a retry never creates a second claim.
"""
from __future__ import annotations

from typing import Optional

from ..integrations.clients import ClaimCreationAPI
from ..integrations.contracts import ClaimCreationRequest, ClaimCreationResponse, KongHeaders
from ..integrations.guidewire_mapper import to_guidewire
from ..models import GoldenClaim
from ..observability import log_step


@log_step(kind="helper")
def build_request(g: GoldenClaim, transaction_id: Optional[str] = None,
                  correlation_id: Optional[str] = None) -> tuple[KongHeaders, ClaimCreationRequest]:
    headers = KongHeaders(idempotency_key=g.claim_key, transaction_id=transaction_id, correlation_id=correlation_id)
    return headers, ClaimCreationRequest.model_validate(to_guidewire(g))


def create(g: GoldenClaim, api: ClaimCreationAPI, transaction_id: Optional[str] = None,
           correlation_id: Optional[str] = None) -> tuple[ClaimCreationResponse, dict, list[str]]:
    """Returns (parsed response, request sent, notes). Raises UpstreamError when Guidewire refuses."""
    headers, req = build_request(g, transaction_id, correlation_id)
    raw = api.create_claim(idempotency_key=headers.idempotency_key, body=req.model_dump(),
                           headers=headers.as_headers())
    res = ClaimCreationResponse.model_validate(raw)
    extra = f" (recovered after {res.recovered_after})" if res.recovered_after else ""
    return res, {"headers": headers.as_headers(), "body": req.model_dump()}, \
        [f"Kong -> Guidewire claim {res.claim_number}{extra}"]
