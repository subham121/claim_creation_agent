"""Dummy downstream services for the pilot scaffold (policy, claims search, customer data,
Kong -> Guidewire ClaimCenter, FNOL Express). Runs in-process via TestClient, or standalone:

    uvicorn fnol_agent.mock_services.app:app --port 8099
"""
from __future__ import annotations

import itertools
from datetime import date

from fastapi import FastAPI, Header, HTTPException, Response
from pydantic import BaseModel

app = FastAPI(title="FNOL dummy services")

POLICIES = {
    "PA-100245": {"lob": "AUTO", "status": "ACTIVE", "effective": "2026-01-01", "expiry": "2026-12-31",
                  "insured": {"name": "Ravi Kumar", "phone": "+919845011223", "email": "ravi.kumar@example.com"},
                  "vehicles": [{"vin": "1HGCM82633A004352", "make_model": "Honda City"}],
                  "agency_name": "Trustline Insurance Agency"},
    "PA-200310": {"lob": "AUTO", "status": "ACTIVE", "effective": "2026-04-01", "expiry": "2027-03-31",
                  "insured": {"name": "Lakeview Foods Pvt Ltd", "phone": "+918041102200",
                              "email": "ops@lakeviewfoods.example.com"},
                  "vehicles": [{"vin": "3FADP4BJ7FM123456", "make_model": "Tata Ace"}],
                  "agency_name": "Shield Brokers"},
    "GL-300871": {"lob": "GL", "status": "ACTIVE", "effective": "2026-04-01", "expiry": "2027-03-31",
                  "insured": {"name": "Lakeview Foods Pvt Ltd", "phone": "+918041102200",
                              "email": "ops@lakeviewfoods.example.com"},
                  "vehicles": [], "agency_name": "Shield Brokers"},
    "PA-100777": {"lob": "AUTO", "status": "ACTIVE", "effective": "2026-02-15", "expiry": "2027-02-14",
                  "insured": {"name": "Meera Nair", "phone": "+919900044556", "email": "meera@example.com"},
                  "vehicles": [{"vin": "2T1BURHE5JC012345", "make_model": "Toyota Corolla"}],
                  "agency_name": "Trustline Insurance Agency"},
    "PA-400512": {"lob": "AUTO", "status": "ACTIVE", "effective": "2026-06-01", "expiry": "2027-05-31",
                  "insured": {"name": "Arjun Rao", "phone": "+919886077881", "email": "arjun.rao@example.com"},
                  "vehicles": [{"vin": "MA3EWDE1S00123456", "make_model": "Maruti Swift"}],
                  "agency_name": "Trustline Insurance Agency"},
    "PA-100888": {"lob": "AUTO", "status": "ACTIVE", "effective": "2026-03-01", "expiry": "2027-02-28",
                  "insured": {"name": "Farhan Ali", "phone": "+919742055667", "email": "farhan@example.com"},
                  "vehicles": [{"vin": "MALBM51BLAM123456", "make_model": "Hyundai i20"}],
                  "agency_name": "Trustline Insurance Agency"},
    "PA-SLOW-0001": {"lob": "AUTO", "status": "ACTIVE", "effective": "2026-01-01", "expiry": "2026-12-31",
                     "insured": {"name": "Slow Gateway Test", "phone": "+910000000000", "email": "t@example.com"},
                     "vehicles": [], "agency_name": "Test"},
}
EXISTING_CLAIMS = [{"claim_number": "CLM-AU-000981", "policy_number": "PA-400512", "date_of_loss": "2026-11-20"}]

_claim_seq = itertools.count(1001)
_draft_seq = itertools.count(501)
CREATED: dict[str, dict] = {}            # idempotency key -> created claim
DRAFTS: dict[str, dict] = {}
_slow_once: set[str] = set()


def reset() -> None:
    CREATED.clear(); DRAFTS.clear(); _slow_once.clear()


@app.get("/policy/v1/policies/{policy_number}")
def get_policy(policy_number: str):
    p = POLICIES.get(policy_number)
    if not p:
        raise HTTPException(404, "policy not found")
    return {"policy_number": policy_number, **p}


class ClaimSearch(BaseModel):
    policy_number: str
    date_of_loss: str


@app.post("/claims/v1/search")
def search_claims(q: ClaimSearch):
    hits = [c for c in EXISTING_CLAIMS + [v["claim"] for v in CREATED.values()]
            if c["policy_number"] == q.policy_number and c["date_of_loss"] == q.date_of_loss]
    return {"matches": hits}


@app.get("/customer/v1/customers")
def get_customer(policy_number: str):
    p = POLICIES.get(policy_number)
    if not p:
        raise HTTPException(404, "customer not found")
    i = p["insured"]
    v = p["vehicles"][0] if p["vehicles"] else {}
    return {"insured_name": i["name"], "insured_phone": i["phone"], "insured_email": i["email"],
            "agency_name": p["agency_name"], "vehicle_make_model": v.get("make_model"),
            "vehicle_vin": v.get("vin")}


class GwClaimRequest(BaseModel):
    external_ref: str
    lob: str
    policy_number: str
    date_of_loss: str
    payload: dict


@app.post("/kong/guidewire/v1/claims", status_code=201)
def create_claim(req: GwClaimRequest, response: Response, idempotency_key: str = Header(...)):
    if idempotency_key in CREATED:                       # replay: same answer, no second claim
        response.status_code = 200
        return CREATED[idempotency_key]["response"]
    prefix = "CLM-AU" if req.lob == "AUTO" else "CLM-GL"
    claim_number = f"{prefix}-{next(_claim_seq):06d}"
    body = {"claim_number": claim_number, "external_ref": req.external_ref, "status": "OPEN"}
    CREATED[idempotency_key] = {"response": body, "claim": {
        "claim_number": claim_number, "policy_number": req.policy_number, "date_of_loss": req.date_of_loss}}
    if req.policy_number == "PA-SLOW-0001" and idempotency_key not in _slow_once:
        _slow_once.add(idempotency_key)                  # simulate: claim created but gateway times out
        raise HTTPException(504, "gateway timeout")
    return body


@app.get("/kong/guidewire/v1/claims")
def find_claim(externalRef: str):
    for v in CREATED.values():
        if v["response"]["external_ref"] == externalRef:
            return {"matches": [v["response"]]}
    return {"matches": []}


class DraftRequest(BaseModel):
    claim_key: str
    lob: str
    reasons: list[str]
    golden_claim: dict
    evidence: list[str]
    priority: str = "NORMAL"
    summary: str | None = None              # Azure OpenAI note for the CSR
    recommendations: list[dict] = []        # LLM tie-break suggestions per conflicting field


@app.post("/fnolexpress/v1/drafts", status_code=201)
def create_draft(req: DraftRequest):
    draft_id = f"DRF-{next(_draft_seq)}"
    DRAFTS[draft_id] = {"draft_id": draft_id, "created": date.today().isoformat(), **req.model_dump()}
    return {"draft_id": draft_id, "status": "IN_CSR_QUEUE"}
