"""Data contracts: the input document (one per attachment) and the golden claim (one per case + LOB)."""
from __future__ import annotations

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

    @property
    def claim_key(self) -> str:
        return f"{self.case_id}-{self.lob}"

    def value(self, name: str) -> Any:
        f = self.fields.get(name)
        return None if f is None else f.value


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


class ValidationResult(BaseModel):
    verdict: Verdict
    missing: list[str] = []          # fields enrichment should fill or confirm
    reasons: list[str] = []
    duplicate_of: Optional[str] = None


class StpResult(BaseModel):
    passed: bool
    min_confidence: float
    email_only_share: float
    failed_checks: list[str] = []
    low_confidence_fields: list[str] = []
    email_only_fields: list[str] = []
    triage_flags: list[str] = []
