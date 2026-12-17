"""Typed request / response contracts for every external API the agents call (docs/PIPELINE_DESIGN.md §5-§7).

Agents never hand a golden claim to an API. They build one of these requests from the few fields the API
needs (`from_golden`), call the client, and parse the answer into the response model. That gives:

  * one place that says which reconciled fields each API needs (`REQUIRED_INPUTS`), so a check whose inputs
    are missing is SKIPPED with a MISSING_FIELD hint instead of sending a half-empty request;
  * responses that are validated before any rule reads them (a changed upstream shape fails loudly);
  * request / response objects that are stored in the validation results and the audit trail.

Field names on the wire are placeholders until each API's contract is confirmed (tickets in placeholders.py).
"""
from __future__ import annotations

from typing import Any, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field

from ..models import GoldenClaim


class _Contract(BaseModel):
    model_config = ConfigDict(extra="ignore")

    @classmethod
    def missing_inputs(cls, g: GoldenClaim) -> list[str]:
        return [f for f in REQUIRED_INPUTS.get(cls.__name__, []) if g.value(f) in (None, "", [])]


# ------------------------------------------------------------------ policy verification (S15 / D04)
class PolicyVerificationRequest(_Contract):
    policy_number: str
    date_of_loss: Optional[str] = None
    lob: str

    @classmethod
    def from_golden(cls, g: GoldenClaim) -> "PolicyVerificationRequest":
        return cls(policy_number=g.value("policy_number"), date_of_loss=g.value("date_of_loss"), lob=g.lob)


class Insured(_Contract):
    name: Optional[str] = None
    phone: Optional[str] = None
    email: Optional[str] = None


class PolicyVerificationResponse(_Contract):
    found: bool = True
    policy_number: str
    lob: str
    status: str                                   # ACTIVE, LAPSED, CANCELLED...
    effective: str
    expiry: str
    insured: Insured = Insured()
    agency_name: Optional[str] = None
    vehicles: list[dict[str, Any]] = []

    def in_force(self, day: Optional[str]) -> bool:
        return bool(day) and self.effective <= day <= self.expiry


# ------------------------------------------------------------------ duplicate claim search (S16 / D05)
class DuplicateSearchRequest(_Contract):
    policy_number: str
    date_of_loss: str

    @classmethod
    def from_golden(cls, g: GoldenClaim) -> "DuplicateSearchRequest":
        return cls(policy_number=g.value("policy_number"), date_of_loss=g.value("date_of_loss"))


class ExistingClaim(_Contract):
    claim_number: str
    policy_number: Optional[str] = None
    date_of_loss: Optional[str] = None


class DuplicateSearchResponse(_Contract):
    matches: list[ExistingClaim] = []


# ------------------------------------------------------------------ customer data (enrichment, S26 / D06)
class CustomerLookupRequest(_Contract):
    policy_number: str

    @classmethod
    def from_golden(cls, g: GoldenClaim) -> "CustomerLookupRequest":
        return cls(policy_number=g.value("policy_number"))


class CustomerLookupResponse(_Contract):
    insured_name: Optional[str] = None
    insured_phone: Optional[str] = None
    insured_email: Optional[str] = None
    agency_name: Optional[str] = None
    vehicle_make_model: Optional[str] = None
    vehicle_vin: Optional[str] = None


# ------------------------------------------------------------------ claim creation via Kong (S20 / D07-D09)
class KongHeaders(_Contract):
    """Headers the Kong gateway expects. Idempotency-Key makes a retry return the same claim."""
    idempotency_key: str = Field(serialization_alias="Idempotency-Key")
    transaction_id: Optional[str] = Field(None, serialization_alias="X-Transaction-Id")
    correlation_id: Optional[str] = Field(None, serialization_alias="X-Correlation-Id")   # audit run_id

    def as_headers(self) -> dict[str, str]:
        return {k: v for k, v in self.model_dump(by_alias=True).items() if v}


class ClaimCreationRequest(_Contract):
    """Body POSTed to Kong -> Guidewire ClaimCenter (built by guidewire_mapper.to_guidewire)."""
    external_ref: str                              # claim_key: the business idempotency key
    lob: str
    policy_number: str
    date_of_loss: str
    payload: dict[str, Any]                        # Guidewire FNOL payload


class ClaimCreationResponse(_Contract):
    claim_number: str
    external_ref: Optional[str] = None
    status: str = "OPEN"
    recovered_after: Optional[str] = None          # set when a timeout was recovered by lookup


# ------------------------------------------------------------------ which reconciled fields each API needs
REQUIRED_INPUTS: dict[str, list[str]] = {
    "PolicyVerificationRequest": ["policy_number"],
    "DuplicateSearchRequest": ["policy_number", "date_of_loss"],
    "CustomerLookupRequest": ["policy_number"],
    "ClaimCreationRequest": ["policy_number", "date_of_loss"],
}

CheckStatus = Literal["PASS", "FAIL", "SKIPPED", "ERROR"]
