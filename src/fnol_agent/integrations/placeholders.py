"""Placeholders for the third-party APIs that are not ready yet.

Each class documents the contract the agents rely on. To go live, replace the body of each method with
the real call (through Kong where applicable), keep the signature and return shape, and translate any
failure into UpstreamError. Until then every call raises IntegrationPending, and the orchestrator
routes the claim to FNOL Express (or parks the case if FNOL Express itself is not ready).

The local dummy versions of these contracts live in `mock_services/app.py` (FNOL_INTEGRATIONS=mock).
Authentication should use the App Service managed identity (DefaultAzureCredential) or Key Vault
references; nothing here should hold a secret.
"""
from __future__ import annotations

from typing import Optional

from .clients import IntegrationPending


def _pending(system: str, ticket: str) -> IntegrationPending:
    return IntegrationPending(f"{system} integration not implemented yet ({ticket})")


class PolicyAPIPlaceholder:
    """Validation agent: policy check (workbook S15, dependency D04).

    get(policy_number) -> None if not found, else:
        {"policy_number": str, "lob": "AUTO"|"GL", "status": "ACTIVE"|..., "effective": "YYYY-MM-DD",
         "expiry": "YYYY-MM-DD", "insured": {"name", "phone", "email"}, "vehicles": [{"vin", "make_model"}],
         "agency_name": str}
    """

    def get(self, policy_number: str) -> Optional[dict]:
        # TODO(D04): GET {POLICY_API_BASE}/policies/{policy_number}
        raise _pending("Policy API", "S15 / D04")


class ClaimsSearchAPIPlaceholder:
    """Validation agent: duplicate check (S16, D05).

    find(policy_number, date_of_loss) -> [{"claim_number": str, "policy_number": str, "date_of_loss": str}]
    """

    def find(self, policy_number: str, date_of_loss: str) -> list[dict]:
        # TODO(D05): Guidewire claim search by policy number + loss date, via Kong
        raise _pending("Claims search API", "S16 / D05")


class CustomerDataAPIPlaceholder:
    """Enrichment agent: read-only system of record (S26, D06).

    lookup(policy_number) -> None if not found, else any of:
        {"insured_name", "insured_phone", "insured_email", "agency_name", "vehicle_make_model", "vehicle_vin"}
    """

    def lookup(self, policy_number: str) -> Optional[dict]:
        # TODO(D06): GET {CUSTOMER_API_BASE}/customers?policy_number=...
        raise _pending("Customer data API", "S26 / D06")


class ClaimCreationAPIPlaceholder:
    """Validation agent: create the claim in Guidewire ClaimCenter through Kong (S19-S21, D07-D09).

    create_claim(idempotency_key, body) -> {"claim_number": str, "external_ref": str, "status": str}
        body = guidewire_mapper.to_guidewire(golden); idempotency_key = claim_key (case_id-LOB).
        Must never create two claims for one key. On 502/503/504 or a timeout, look the claim up with
        find_by_ref before retrying (see integrations.clients.GuidewireClient for the reference logic).
    find_by_ref(external_ref) -> the created claim or None
    """

    def create_claim(self, idempotency_key: str, body: dict, headers: Optional[dict] = None) -> dict:
        # TODO(D07, D08, D09): POST {KONG_BASE}/guidewire/claims with Idempotency-Key header
        raise _pending("Kong / Guidewire claim creation", "S20 / D07-D09")

    def find_by_ref(self, external_ref: str) -> Optional[dict]:
        # TODO(D09): GET {KONG_BASE}/guidewire/claims?externalRef=...
        raise _pending("Kong / Guidewire claim lookup", "S21 / D09")


class FnolExpressAPIPlaceholder:
    """FNOL Express agent: CSR draft (S30, D11).

    create_draft(body) -> {"draft_id": str, "status": str}
        body = {"claim_key", "lob", "reasons": [str], "summary": str|None, "golden_claim": dict,
                "evidence": [uri], "priority": "HIGH"|"NORMAL", "recommendations": [...]}
    The CSR's resubmit / close comes back to this app on POST /fnol-express/callback (see api.py).
    """

    def create_draft(self, body: dict) -> dict:
        # TODO(D11): POST {FNOL_EXPRESS_BASE}/drafts
        raise _pending("FNOL Express draft API", "S30 / D11")
