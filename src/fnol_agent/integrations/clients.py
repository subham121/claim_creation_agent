"""Clients for every system the agents call (WBS 1.4 interface contracts).

All tools are read-only except GuidewireClient.create_claim and FnolExpressClient.create_draft,
and only the claim-writer / CSR-handoff nodes receive those (tool permission scoping).
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

import httpx

from .. import config


class UpstreamError(Exception):
    pass


def make_http(base_url: str | None = None) -> httpx.Client:
    """Real HTTP client. In local/dev mode pass a TestClient(mock app) instead (see orchestrator)."""
    return httpx.Client(base_url=base_url or config.ENDPOINTS.base_url, timeout=config.HTTP_TIMEOUT_S)


@dataclass
class PolicyClient:
    http: httpx.Client

    def get(self, policy_number: str) -> Optional[dict]:
        r = self.http.get(config.ENDPOINTS.policy.format(policy_number=policy_number))
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.json()


@dataclass
class ClaimsSearchClient:
    http: httpx.Client

    def find(self, policy_number: str, date_of_loss: str) -> list[dict]:
        r = self.http.post(config.ENDPOINTS.claims_search,
                           json={"policy_number": policy_number, "date_of_loss": date_of_loss})
        r.raise_for_status()
        return r.json()["matches"]


@dataclass
class CustomerDataClient:
    http: httpx.Client

    def lookup(self, policy_number: str) -> Optional[dict]:
        r = self.http.get(config.ENDPOINTS.customer, params={"policy_number": policy_number})
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.json()


@dataclass
class GuidewireClient:
    """Calls Guidewire ClaimCenter through the Kong gateway. Idempotent: never creates two claims."""
    http: httpx.Client

    def find_by_ref(self, external_ref: str) -> Optional[dict]:
        r = self.http.get(config.ENDPOINTS.gw_claims, params={"externalRef": external_ref})
        r.raise_for_status()
        m = r.json()["matches"]
        return m[0] if m else None

    def create_claim(self, idempotency_key: str, body: dict) -> dict:
        last_err = None
        for attempt in range(1, config.GW_MAX_RETRIES + 1):
            try:
                r = self.http.post(config.ENDPOINTS.gw_claims, json=body,
                                   headers={"Idempotency-Key": idempotency_key})
                if r.status_code in (200, 201):
                    return r.json()
                if r.status_code in (502, 503, 504):
                    # Unknown state: the claim may exist. Look it up before any retry.
                    found = self.find_by_ref(body["external_ref"])
                    if found:
                        return {**found, "recovered_after": f"{r.status_code} on attempt {attempt}"}
                    last_err = f"{r.status_code} on attempt {attempt}"
                    continue
                raise UpstreamError(f"Guidewire rejected claim: {r.status_code} {r.text[:200]}")
            except httpx.TransportError as e:
                last_err = str(e)
                found = self.find_by_ref(body["external_ref"])
                if found:
                    return found
        raise UpstreamError(f"Guidewire create failed after retries: {last_err}")


@dataclass
class FnolExpressClient:
    http: httpx.Client

    def create_draft(self, body: dict) -> dict:
        r = self.http.post(config.ENDPOINTS.fnol_express_drafts, json=body)
        r.raise_for_status()
        return r.json()


@dataclass
class Clients:
    policy: PolicyClient
    claims: ClaimsSearchClient
    customer: CustomerDataClient
    guidewire: GuidewireClient
    fnol_express: FnolExpressClient

    @classmethod
    def from_http(cls, http: httpx.Client) -> "Clients":
        return cls(PolicyClient(http), ClaimsSearchClient(http), CustomerDataClient(http),
                   GuidewireClient(http), FnolExpressClient(http))
