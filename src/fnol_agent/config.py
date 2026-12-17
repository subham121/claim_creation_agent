"""Business configuration for the pilot. Everything claims ops must sign off lives here.

The values below are the DEFAULTS. In Azure they are overridden at start-up from a Cosmos DB document
(container `app_config`, id `fnol-business-rules`, see `apply_overrides` and `azure_cosmos.CosmosConfigStore`),
so claims ops can change a threshold without a redeploy. Agents always read `config.X` at call time.

Values marked (ASSUMPTION) are placeholders until the design questions are closed.
"""
import os
from dataclasses import dataclass, field
from typing import Any, Optional

from pydantic import BaseModel, ConfigDict, Field

# --- STP policy (WBS 1.3) ---
STP_MIN_FIELD_CONFIDENCE = 0.95      # (ASSUMPTION) applies to every *required* field
EMAIL_ONLY_MAX_SHARE = 0.50          # share of required fields that may come only from the email body
MAX_RETRIES = 5                      # validate -> enrich -> validate cycles before FNOL Express
STOP_ON_NO_PROGRESS = True           # end retries early if enrichment changed nothing (pointless to repeat)
LOOP_MAX_SECONDS = 300               # wall-clock budget for one claim's enrich/validate loop
LOOP_REPEAT_LIMIT = 2                # same validation fingerprint this many times in a row -> stop
CONFLICT_MIN_CONFIDENCE = 0.90       # a differing value at or above this, from a non-email source, is a conflict

# Free-text fields: different wording is not a conflict; source priority decides
FREE_TEXT_FIELDS = {"loss_location", "loss_description", "damage_area", "event_summary", "injury_description"}

# Triage flags that always force a human, whatever the confidence
TRIAGE_FLAG_FIELDS = {"injury_indicator", "fatality_indicator", "attorney_involved"}

# --- Minimum attributes to create a claim, per LOB (WBS 1.2 / 5.1) ---
REQUIRED_FIELDS = {
    "AUTO": ["policy_number", "insured_name", "insured_phone", "date_of_loss", "loss_location",
             "loss_description", "vehicle_vin", "driver_name"],
    "GL": ["policy_number", "insured_name", "insured_phone", "date_of_loss", "loss_location",
           "loss_description", "claimant_name"],
}

# Fields that systems of record can fill (WBS 6.1). Anything else missing goes to a CSR.
ENRICHABLE_FIELDS = {"insured_name", "insured_phone", "insured_email", "agency_name",
                     "vehicle_make_model", "vehicle_vin"}

# --- Reconciliation strategy (see docs/PIPELINE_DESIGN.md §4) ---
# priority_first: the highest-priority document type wins, confidence breaks ties (strict precedence).
# weighted_score: score = priority weight x field confidence x classification confidence, summed over the
#                 documents that agree; the highest score wins (agreement between sources counts).
RECONCILIATION_STRATEGY = "priority_first"
PRIORITY_DECAY = 0.85                # weighted_score: weight of rank r = PRIORITY_DECAY ** r
MIN_CANDIDATE_CONFIDENCE = 0.30      # extracted values below this are ignored as noise
LOB_MIN_CONFIDENCE = 0.60            # LOB tag below this: document is shared context, not a claim of its own
CLAIM_IDENTITY_FIELDS = {"AUTO": ["policy_number", "date_of_loss", "vehicle_vin"],
                         "GL": ["policy_number", "date_of_loss", "claimant_name"]}

# --- Source priority (WBS 1.2 field precedence matrix). Lower index wins. ---
DEFAULT_PRIORITY = ["ACORD_2", "ACORD_3", "ACORD_1", "POLICE_REPORT", "MEDICAL_REPORT", "REPAIR_ESTIMATE",
                    "VEHICLE_IMAGE", "DASHCAM_VIDEO", "ENRICHMENT", "EMAIL_BODY", "OTHER"]
FIELD_PRIORITY_OVERRIDES = {
    "reporter_name": ["EMAIL_BODY"],
    "reporter_role": ["EMAIL_BODY"],
    "injury_description": ["MEDICAL_REPORT"],
    "treatment_provider": ["MEDICAL_REPORT"],
    "police_report_number": ["POLICE_REPORT"],
    "damage_severity": ["REPAIR_ESTIMATE", "VEHICLE_IMAGE"],
}

# --- Classification helpers ---
CLAIM_ANCHORS = {"ACORD_1", "ACORD_2", "ACORD_3"}
SUBMISSION_ANCHORS = {"ACORD_125", "ACORD_126", "ACORD_127", "ACORD_140", "LOSS_RUN"}
LOB_ANCHORS = {"ACORD_2": "AUTO", "ACORD_3": "GL"}
VEHICLE_EVIDENCE = {"VEHICLE_IMAGE", "DASHCAM_VIDEO", "REPAIR_ESTIMATE"}

# --- Azure OpenAI reasoning (WBS 1.x LLM design). Routing stays rule-based; the LLM only
#     analyses text and explains. Each use can be switched off from the Cosmos config document. ---
LLM_TIE_BREAKER = True          # pick one cited candidate for a conflicting field, or say "unsure"
LLM_TEXT_TRIAGE = True          # read free text for injury / fatality / attorney signals (can only ADD flags)
LLM_CSR_SUMMARY = True          # plain-language summary on the FNOL Express draft
LLM_TIE_BREAK_MIN_CONFIDENCE = 0.80   # the model's own confidence needed to accept a tie-break
TEXT_FIELDS_FOR_TRIAGE = ["loss_description", "event_summary", "injury_description", "email_body_text"]


@dataclass(frozen=True)
class Endpoints:
    """Dummy endpoints. In local mode they are served in-process by mock_services.app."""
    base_url: str = field(default_factory=lambda: os.getenv("FNOL_API_BASE", "http://mock.local"))
    policy: str = "/policy/v1/policies/{policy_number}"
    claims_search: str = "/claims/v1/search"
    customer: str = "/customer/v1/customers"
    gw_claims: str = "/kong/guidewire/v1/claims"            # via Kong middleware
    fnol_express_drafts: str = "/fnolexpress/v1/drafts"


ENDPOINTS = Endpoints()

# --- Enrichment planner: actions (APIs) and which hint codes they answer (docs/PIPELINE_DESIGN.md §7) ---
# inputs: golden fields the request needs; provides: golden field <- response key
ENRICHMENT_ACTIONS: dict[str, dict] = {
    "customer_lookup": {"client": "customer", "inputs": ["policy_number"],
                        "provides": {"insured_name": "insured_name", "insured_phone": "insured_phone",
                                     "insured_email": "insured_email", "agency_name": "agency_name",
                                     "vehicle_make_model": "vehicle_make_model", "vehicle_vin": "vehicle_vin"}},
}
HINT_ACTIONS = {"MISSING_FIELD": ["customer_lookup"], "LOW_CONFIDENCE": ["customer_lookup"],
                "EMAIL_ONLY": ["customer_lookup"], "INVALID_FORMAT": ["customer_lookup"]}

# --- Circuit breaker per external API (consecutive failures -> open for a cool-down) ---
BREAKER_FAILURE_THRESHOLD = 5
BREAKER_RESET_SECONDS = 60.0

# --- Intake (request queue) ---
REQUEST_MAX_AGE_HOURS = 72          # older requests are rejected as stale
REQUEST_LEASE_SECONDS = 600         # an IN_PROGRESS request not finished by then is put back as READY
HTTP_TIMEOUT_S = float(os.getenv("FNOL_HTTP_TIMEOUT", "10"))
GW_MAX_RETRIES = 3
GW_RETRY_BACKOFF_S = 0.0         # seconds; multiplied by the attempt number (set e.g. 2.0 in Azure)


# ------------------------------------------------------------------ overrides from Cosmos DB
class BusinessRules(BaseModel):
    """Shape of the `rules` object in the Cosmos config document. Every key is optional;
    unknown keys are rejected so a typo in the document fails loudly instead of being ignored."""
    model_config = ConfigDict(extra="forbid")

    stp_min_field_confidence: Optional[float] = Field(None, ge=0, le=1)
    email_only_max_share: Optional[float] = Field(None, ge=0, le=1)
    max_retries: Optional[int] = Field(None, ge=0, le=10)
    stop_on_no_progress: Optional[bool] = None
    loop_max_seconds: Optional[int] = Field(None, ge=1)
    loop_repeat_limit: Optional[int] = Field(None, ge=1, le=10)
    reconciliation_strategy: Optional[str] = Field(None, pattern="^(priority_first|weighted_score)$")
    priority_decay: Optional[float] = Field(None, gt=0, le=1)
    min_candidate_confidence: Optional[float] = Field(None, ge=0, le=1)
    lob_min_confidence: Optional[float] = Field(None, ge=0, le=1)
    claim_identity_fields: Optional[dict[str, list[str]]] = None
    enrichment_actions: Optional[dict[str, dict]] = None
    hint_actions: Optional[dict[str, list[str]]] = None
    breaker_failure_threshold: Optional[int] = Field(None, ge=1)
    breaker_reset_seconds: Optional[float] = Field(None, ge=0)
    request_max_age_hours: Optional[int] = Field(None, ge=1)
    request_lease_seconds: Optional[int] = Field(None, ge=10)
    conflict_min_confidence: Optional[float] = Field(None, ge=0, le=1)
    free_text_fields: Optional[list[str]] = None
    triage_flag_fields: Optional[list[str]] = None
    required_fields: Optional[dict[str, list[str]]] = None
    enrichable_fields: Optional[list[str]] = None
    default_priority: Optional[list[str]] = None
    field_priority_overrides: Optional[dict[str, list[str]]] = None
    claim_anchors: Optional[list[str]] = None
    submission_anchors: Optional[list[str]] = None
    lob_anchors: Optional[dict[str, str]] = None
    vehicle_evidence: Optional[list[str]] = None
    gw_max_retries: Optional[int] = Field(None, ge=1, le=10)
    gw_retry_backoff_s: Optional[float] = Field(None, ge=0, le=60)
    llm_tie_breaker: Optional[bool] = None
    llm_text_triage: Optional[bool] = None
    llm_csr_summary: Optional[bool] = None
    llm_tie_break_min_confidence: Optional[float] = Field(None, ge=0, le=1)
    text_fields_for_triage: Optional[list[str]] = None


_SETS = {"FREE_TEXT_FIELDS", "TRIAGE_FLAG_FIELDS", "ENRICHABLE_FIELDS", "CLAIM_ANCHORS",
         "SUBMISSION_ANCHORS", "VEHICLE_EVIDENCE"}
_DEFAULTS: dict[str, Any] = {}
ACTIVE_SOURCE = "defaults"       # where the live rules came from (shown by the /health endpoint)


def apply_overrides(rules: dict[str, Any], source: str = "override") -> list[str]:
    """Validate `rules` and apply them on top of the defaults. Returns the names that changed.
    Calling it again starts from the defaults, so removing a key from the document reverts it."""
    global ACTIVE_SOURCE
    parsed = BusinessRules.model_validate(rules or {})
    g = globals()
    if not _DEFAULTS:
        _DEFAULTS.update({k.upper(): g[k.upper()] for k in BusinessRules.model_fields})
    for name, value in _DEFAULTS.items():
        g[name] = value
    changed = []
    for key, value in parsed.model_dump(exclude_none=True).items():
        name = key.upper()
        g[name] = set(value) if name in _SETS else value
        changed.append(name)
    ACTIVE_SOURCE = source
    return changed


def snapshot() -> dict[str, Any]:
    """The live rules, JSON-friendly (for /health and audit)."""
    g = globals()
    return {k: (sorted(g[k.upper()]) if isinstance(g[k.upper()], set) else g[k.upper()])
            for k in BusinessRules.model_fields}
