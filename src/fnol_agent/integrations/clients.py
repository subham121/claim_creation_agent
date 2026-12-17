"""Clients for every system the agents call (WBS 1.4 interface contracts).

Each system has an interface (Protocol) and two implementations:

  * the HTTP client in this module, which talks to the local dummy services (`FNOL_INTEGRATIONS=mock`),
    used for development, tests and demos;
  * a placeholder in `placeholders.py` (`FNOL_INTEGRATIONS=placeholder`, the Azure default) to be
    implemented once the real Policy, Claims search, Customer data, Kong/Guidewire and FNOL Express
    APIs are ready. Until then a placeholder raises IntegrationPending and the orchestrator parks the
    case or hands it to a CSR, so nothing is lost.

All tools are read-only except create_claim and create_draft, and only the validation agent (claim
creation) and the FNOL Express agent receive those (tool permission scoping).
"""
from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Optional, Protocol

import httpx

from .. import config
from ..observability import note_retry


class UpstreamError(Exception):
    """A downstream system failed or rejected the call."""


class IntegrationPending(UpstreamError):
    """The real API is not built yet (placeholder)."""


# ------------------------------------------------------------------ interfaces
class PolicyAPI(Protocol):
    def get(self, policy_number: str) -> Optional[dict]: ...


class ClaimsSearchAPI(Protocol):
    def find(self, policy_number: str, date_of_loss: str) -> list[dict]: ...


class CustomerDataAPI(Protocol):
    def lookup(self, policy_number: str) -> Optional[dict]: ...


class ClaimCreationAPI(Protocol):
    def create_claim(self, idempotency_key: str, body: dict, headers: Optional[dict] = None) -> dict: ...
    def find_by_ref(self, external_ref: str) -> Optional[dict]: ...


class FnolExpressAPI(Protocol):
    def create_draft(self, body: dict) -> dict: ...


def _check(r: httpx.Response, system: str) -> None:
    if r.status_code >= 400:
        raise UpstreamError(f"{system} returned {r.status_code}: {r.text[:200]}")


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
        _check(r, "Policy API")
        return r.json()


@dataclass
class ClaimsSearchClient:
    http: httpx.Client

    def find(self, policy_number: str, date_of_loss: str) -> list[dict]:
        r = self.http.post(config.ENDPOINTS.claims_search,
                           json={"policy_number": policy_number, "date_of_loss": date_of_loss})
        _check(r, "Claims search API")
        return r.json()["matches"]


@dataclass
class CustomerDataClient:
    http: httpx.Client

    def lookup(self, policy_number: str) -> Optional[dict]:
        r = self.http.get(config.ENDPOINTS.customer, params={"policy_number": policy_number})
        if r.status_code == 404:
            return None
        _check(r, "Customer data API")
        return r.json()


@dataclass
class GuidewireClient:
    """Calls Guidewire ClaimCenter through the Kong gateway. Idempotent: never creates two claims."""
    http: httpx.Client

    def find_by_ref(self, external_ref: str) -> Optional[dict]:
        r = self.http.get(config.ENDPOINTS.gw_claims, params={"externalRef": external_ref})
        _check(r, "Guidewire claim lookup")
        m = r.json()["matches"]
        return m[0] if m else None

    def create_claim(self, idempotency_key: str, body: dict, headers: Optional[dict] = None) -> dict:
        last_err = None
        sent = {**(headers or {}), "Idempotency-Key": idempotency_key}
        for attempt in range(1, config.GW_MAX_RETRIES + 1):
            if attempt > 1:
                note_retry("guidewire.create_claim", attempt, last_err or "")
                if config.GW_RETRY_BACKOFF_S:
                    time.sleep(config.GW_RETRY_BACKOFF_S * (attempt - 1))
            try:
                r = self.http.post(config.ENDPOINTS.gw_claims, json=body, headers=sent)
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
        _check(r, "FNOL Express draft API")
        return r.json()


@dataclass
class Clients:
    policy: PolicyAPI
    claims: ClaimsSearchAPI
    customer: CustomerDataAPI
    guidewire: ClaimCreationAPI
    fnol_express: FnolExpressAPI
    http: Optional[httpx.Client] = None            # shared HTTP client, so the auditor can hook every request

    @classmethod
    def from_http(cls, http: httpx.Client) -> "Clients":
        return cls(PolicyClient(http), ClaimsSearchClient(http), CustomerDataClient(http),
                   GuidewireClient(http), FnolExpressClient(http), http)

    def guarded(self, breakers) -> "Clients":
        """Same clients behind per-API circuit breakers (resilience.py)."""
        return Clients(breakers.wrap(self.policy, "policy"), breakers.wrap(self.claims, "claims_search"),
                       breakers.wrap(self.customer, "customer_data"), breakers.wrap(self.guidewire, "guidewire"),
                       breakers.wrap(self.fnol_express, "fnol_express"), self.http)

    def audited(self, auditor) -> "Clients":
        """Same clients with every call recorded as a tool span (and every HTTP request as an api_call)."""
        if self.http is not None:
            auditor.instrument_httpx(self.http)
        return Clients(auditor.instrument(self.policy, "policy"), auditor.instrument(self.claims, "claims_search"),
                       auditor.instrument(self.customer, "customer_data"),
                       auditor.instrument(self.guidewire, "guidewire"),
                       auditor.instrument(self.fnol_express, "fnol_express"), self.http)

    @classmethod
    def placeholders(cls) -> "Clients":
        from . import placeholders as p
        return cls(p.PolicyAPIPlaceholder(), p.ClaimsSearchAPIPlaceholder(), p.CustomerDataAPIPlaceholder(),
                   p.ClaimCreationAPIPlaceholder(), p.FnolExpressAPIPlaceholder())


def build_clients(mode: str) -> Clients:
    """`mock`: in-process dummy services (or a running mock server if FNOL_API_BASE is set).
    `placeholder`: the not-yet-built third-party APIs."""
    if mode == "placeholder":
        return Clients.placeholders()
    if config.ENDPOINTS.base_url != "http://mock.local":
        return Clients.from_http(make_http())
    from fastapi.testclient import TestClient
    from ..mock_services.app import app
    return Clients.from_http(TestClient(app, base_url="http://mock.local"))
