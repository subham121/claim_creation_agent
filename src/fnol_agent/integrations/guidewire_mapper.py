"""Golden claim -> Guidewire ClaimCenter FNOL payload (WBS 7.2). Deterministic; no LLM.

Field names and typelist codes are placeholders until the Kong/Guidewire contract is confirmed.
"""
from ..models import GoldenClaim

LOSS_CAUSE = {"AUTO": "vehcollision", "GL": "generalliability"}   # (ASSUMPTION) Guidewire typelist codes


def to_guidewire(g: GoldenClaim) -> dict:
    v = g.value
    payload = {
        "policyNumber": v("policy_number"),
        "lossDate": v("date_of_loss"),
        "lossCause": LOSS_CAUSE[g.lob],
        "description": v("loss_description"),
        "lossLocation": {"addressLine1": v("loss_location")},
        "reporter": {"name": v("reporter_name"), "role": v("reporter_role")},
        "insured": {"name": v("insured_name"), "phone": v("insured_phone")},
        "documents": g.document_ids,
    }
    if g.lob == "AUTO":
        payload["vehicles"] = [{"vin": v("vehicle_vin"), "makeModel": v("vehicle_make_model"),
                                "driver": v("driver_name")}]
        payload["policeReportNumber"] = v("police_report_number")
    else:
        payload["claimants"] = [{"name": v("claimant_name"), "injury": v("injury_description")}]
    return {"external_ref": g.claim_key, "lob": g.lob, "policy_number": v("policy_number"),
            "date_of_loss": v("date_of_loss"), "payload": payload}
