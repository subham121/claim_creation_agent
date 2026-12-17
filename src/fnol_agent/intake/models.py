"""Intake request contract and the queued request record (docs/PIPELINE_DESIGN.md §1)."""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Literal, Optional

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

ID = r"^[A-Za-z0-9][A-Za-z0-9._:-]{2,63}$"


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class IntakeRequest(BaseModel):
    """Body of POST /requests. Unknown keys are rejected so a caller's typo fails loudly (422)."""
    model_config = ConfigDict(extra="forbid")

    transaction_id: str = Field(pattern=ID, description="caller's unique id; resending it is idempotent")
    case_id: str = Field(pattern=ID, description="one email = one case (extraction JSONs share it)")
    submitted_at: AwareDatetime = Field(default_factory=utcnow)
    source_system: Literal["ACU", "GENAI", "EMAIL_GATEWAY", "MANUAL"] = "ACU"
    document_ids: list[str] = Field(default_factory=list, max_length=200,
                                    description="documents the caller expects; missing ones defer the request")
    case_ref: Optional[str] = Field(None, max_length=512, description="where the JSONs are (folder in dev)")
    priority: Literal["NORMAL", "HIGH"] = "NORMAL"
    metadata: dict[str, Any] = Field(default_factory=dict)

    def payload_hash(self) -> str:
        body = self.model_dump(mode="json", exclude={"transaction_id", "submitted_at"})
        return hashlib.sha256(json.dumps(body, sort_keys=True).encode()).hexdigest()[:32]


class RequestStatus(str, Enum):
    READY = "READY"                          # queued, waiting for a worker
    IN_PROGRESS = "IN_PROGRESS"              # picked up (leased) by a worker
    WAITING = "WAITING"                      # at least one claim waits for a CSR in FNOL Express
    CLAIM_CREATED = "CLAIM_CREATED"          # every claim of the case created in Guidewire
    PARTIALLY_CREATED = "PARTIALLY_CREATED"  # some claims created, the others closed or parked
    CLAIM_FAILED = "CLAIM_FAILED"            # no claim created (closed by CSR, parked, or processing error)
    REJECTED = "REJECTED"                    # failed a pre-check, or not a claim (submission, unusable input)
    DUPLICATE = "DUPLICATE"                  # the same case is already being or has been processed


FINAL = {RequestStatus.CLAIM_CREATED, RequestStatus.PARTIALLY_CREATED, RequestStatus.CLAIM_FAILED,
         RequestStatus.REJECTED, RequestStatus.DUPLICATE}
ACTIVE_OR_DONE = {RequestStatus.IN_PROGRESS, RequestStatus.WAITING, RequestStatus.CLAIM_CREATED,
                  RequestStatus.PARTIALLY_CREATED}


class StatusChange(BaseModel):
    status: RequestStatus
    at: str
    reason: str = ""


class RequestRecord(BaseModel):
    """One item in the request_queue container (partition key /transaction_id)."""
    id: str                                   # = transaction_id
    transaction_id: str
    case_id: str
    status: RequestStatus = RequestStatus.READY
    request: dict[str, Any]
    payload_hash: str
    enqueued_at: str
    available_at: str                         # not picked before this (deferred requests)
    picked_at: Optional[str] = None
    lease_until: Optional[str] = None
    worker_id: Optional[str] = None
    attempts: int = 0                         # times a worker picked it up
    deferrals: int = 0
    reason_code: Optional[str] = None         # pre-check / outcome code, e.g. STALE_REQUEST
    reason: Optional[str] = None
    duplicate_of: Optional[str] = None
    run_id: Optional[str] = None
    result: dict[str, Any] = {}               # case outcome: claims, claim numbers, drafts
    history: list[StatusChange] = []
    etag: Optional[str] = Field(None, exclude=True)   # Cosmos optimistic concurrency, not stored

    def move(self, status: RequestStatus, reason: str = "", code: Optional[str] = None) -> "RequestRecord":
        self.status = status
        if code is not None:
            self.reason_code = code
        if reason:
            self.reason = reason
        self.history.append(StatusChange(status=status, at=utcnow().isoformat(), reason=reason))
        return self
