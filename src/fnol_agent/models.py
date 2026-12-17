"""Data contracts: the input document (one per attachment) and the golden claim (one per case + LOB)."""
from __future__ import annotations

import re
from enum import Enum
from typing import Any, Literal, Optional

from pydantic import BaseModel, ConfigDict, Field

LOB = Literal["AUTO", "GL"]


# ----------------------------- input -----------------------------
class FieldValue(BaseModel):
    value: Any
    confidence: float = Field(ge=0, le=1)
    page: Optional[int] = None
    bbox: Optional[list[float]] = None
    raw_text: Optional[str] = None


class EmailMeta(BaseModel):
    model_config = ConfigDict(populate_by_name=True)
    message_id: str
    thread_id: Optional[str] = None
    from_: str = Field(alias="from")
    subject: str
    received_at: str


class Source(BaseModel):
    file_name: str
    mime_type: str
    page_range: Optional[str] = None
    segment_of: Optional[str] = None
    evidence_uri: str


class Classification(BaseModel):
    line_of_business: Optional[LOB] = None
    lob_confidence: float = 0.0
    business_process: Literal["CLAIM", "SUBMISSION", "UNKNOWN"]
    bp_confidence: float = 0.0
    document_type: str
    doc_type_confidence: float = 0.0


class Extraction(BaseModel):
    fields: dict[str, FieldValue]


class ExtractionDocument(BaseModel):
    """One JSON per attachment/segment, as produced by GenAI/ACU."""
    model_config = ConfigDict(extra="forbid")
    schema_version: Literal["1.0"]
    document_id: str
    case_id: str
    email: EmailMeta
    source: Source
    classification: Classification
    extraction: Extraction
    processing: Optional[dict[str, Any]] = None


# ----------------------------- output -----------------------------
class Candidate(BaseModel):
    value: Any
    source: str            # document type, ENRICHMENT or CSR
    document_id: Optional[str] = None
    confidence: float
    page: Optional[int] = None
    evidence_uri: Optional[str] = None


class GoldenField(BaseModel):
    value: Any = None
    confidence: float = 0.0
    status: Literal["resolved", "conflict", "enriched", "csr_override"] = "resolved"
    chosen_by: str = "single_source"
    candidates: list[Candidate] = []

    @property
    def sources(self) -> set[str]:
        return {c.source for c in self.candidates}


class Conflict(BaseModel):
    field: str
    candidates: list[Candidate]
    note: str = ""
    recommended: Optional[Candidate] = None   # LLM tie-break suggestion for the CSR (never auto-applied
                                               # to a minimum attribute)


class TextFinding(BaseModel):
    """A triage signal found by reading free text (Azure OpenAI), with a verified quote."""
    flag: str                     # one of config.TRIAGE_FLAG_FIELDS
    evidence: str                 # exact words from the document
    field: str
    document_id: Optional[str] = None
    source: str = "AZURE_OPENAI"


class GoldenClaim(BaseModel):
    """Reconciled view of one case for one LOB. This is what validation, STP and mapping read."""
    case_id: str
    lob: LOB
    version: int = 1
    document_ids: list[str] = []
    fields: dict[str, GoldenField] = {}
    conflicts: list[Conflict] = []
    notes: list[str] = []
    siblings: list[str] = []          # other LOB claims from the same email
    text_findings: list[TextFinding] = []
    group: int = 1                    # 2, 3... when one email reports several claims of the same LOB
    identity: dict[str, Any] = {}     # what separates this claim from its siblings (policy, date, VIN...)

    @property
    def slot(self) -> str:
        """Key of this claim inside the case state: AUTO, GL, or AUTO-2 for a second Auto claim."""
        return self.lob if self.group <= 1 else f"{self.lob}-{self.group}"

    @property
    def claim_key(self) -> str:
        return f"{self.case_id}-{self.slot}"

    def value(self, name: str) -> Any:
        f = self.fields.get(name)
        return None if f is None else f.value


_CLAIM_KEY = re.compile(r"^(?P<case>.+)-(?P<slot>(?P<lob>AUTO|GL)(?:-(?P<group>\d+))?)$")


def split_claim_key(claim_key: str) -> tuple[str, str]:
    """`EM-1002-AUTO` -> ("EM-1002", "AUTO"); `EM-1002-AUTO-2` -> ("EM-1002", "AUTO-2")."""
    m = _CLAIM_KEY.match(claim_key or "")
    if not m:
        raise ValueError(f"not a claim key: {claim_key!r}")
    return m["case"], m["slot"]


class Verdict(str, Enum):
    PASS = "PASS"                          # validation + STP passed -> middleware called
    MISSING_REQUIRED = "MISSING_REQUIRED"  # retryable: enrichment may fill
    LOW_CONFIDENCE = "LOW_CONFIDENCE"      # retryable: enrichment may confirm from system of record
    CONFLICT = "CONFLICT"                  # not retryable: documents disagree
    INVALID = "INVALID"                    # not retryable: policy lapsed, loss outside period, bad data
    DUPLICATE = "DUPLICATE"                # not retryable: claim already exists
    TRIAGE_REQUIRED = "TRIAGE_REQUIRED"    # not retryable: injury / fatality / attorney
    CREATE_FAILED = "CREATE_FAILED"        # not retryable: Guidewire rejected or unreachable
    SYSTEM_UNAVAILABLE = "SYSTEM_UNAVAILABLE"  # not retryable here: a downstream API is down or not built yet


RETRYABLE = {Verdict.MISSING_REQUIRED, Verdict.LOW_CONFIDENCE}


class Hint(BaseModel):
    """What a failed check suggests enrichment could do about it. Validation writes these; the
    enrichment planner turns each into an API request (see agents/enrichment.py, config.HINT_ACTIONS)."""
    code: str                         # MISSING_FIELD, LOW_CONFIDENCE, EMAIL_ONLY, INVALID_FORMAT, ...
    field: str
    retryable: bool = True            # False: no system can fix it (conflict, triage, invalid policy)
    detail: str = ""
    lookup_keys: dict[str, Any] = {}  # values enrichment can use to look the field up (policy_number...)


class CheckResult(BaseModel):
    """Outcome of one validation check (one rule or one external verification API)."""
    check: str                        # REQUIRED_FIELDS, DATA_QUALITY, POLICY_VERIFICATION, DUPLICATE_SEARCH, STP
    status: Literal["PASS", "FAIL", "SKIPPED", "ERROR"]
    code: Optional[str] = None        # machine-readable reason, e.g. POLICY_LAPSED
    message: str = ""
    fields: list[str] = []
    hints: list[Hint] = []
    request: Optional[dict[str, Any]] = None     # typed request sent (contracts.py), for traceability
    response: Optional[dict[str, Any]] = None    # parsed response


class ValidationResult(BaseModel):
    verdict: Verdict
    missing: list[str] = []          # fields enrichment should fill or confirm
    reasons: list[str] = []
    duplicate_of: Optional[str] = None
    checks: list[CheckResult] = []   # every check that ran, in order
    hints: list[Hint] = []           # enrichment hints from all failed checks

    def fingerprint(self) -> str:
        """Same verdict + same open hints = no progress (used by the loop circuit breaker)."""
        return self.verdict.value + "|" + ",".join(sorted(f"{h.code}:{h.field}" for h in self.hints))


class EnrichmentCall(BaseModel):
    action: str                       # config.ENRICHMENT_ACTIONS key, e.g. customer_lookup
    request: dict[str, Any] = {}
    status: Literal["OK", "NOT_FOUND", "ERROR", "SKIPPED"] = "OK"
    filled: list[str] = []
    confirmed: list[str] = []
    conflicts: list[str] = []
    error: Optional[str] = None


class EnrichmentAttempt(BaseModel):
    iteration: int
    hints: list[Hint] = []
    calls: list[EnrichmentCall] = []
    unresolved: list[str] = []        # hint fields no action could address
    changed: bool = False


class StpResult(BaseModel):
    passed: bool
    min_confidence: float
    email_only_share: float
    failed_checks: list[str] = []
    low_confidence_fields: list[str] = []
    email_only_fields: list[str] = []
    triage_flags: list[str] = []
