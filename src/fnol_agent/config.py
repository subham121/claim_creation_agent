"""Business configuration for the pilot. Everything claims ops must sign off lives here.

Values marked (ASSUMPTION) are placeholders until the design questions are closed.
"""
import os
from dataclasses import dataclass, field

# --- STP policy (WBS 1.3) ---
STP_MIN_FIELD_CONFIDENCE = 0.95      # (ASSUMPTION) applies to every *required* field
EMAIL_ONLY_MAX_SHARE = 0.50          # share of required fields that may come only from the email body
MAX_RETRIES = 3                      # validate -> enrich -> validate cycles before FNOL Express
STOP_ON_NO_PROGRESS = True           # end retries early if enrichment changed nothing (pointless to repeat)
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
HTTP_TIMEOUT_S = float(os.getenv("FNOL_HTTP_TIMEOUT", "10"))
GW_MAX_RETRIES = 3
