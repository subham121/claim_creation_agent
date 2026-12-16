"""Generates the sample extraction JSONs in samples/ (one JSON per attachment or segment).

Run: python tools/build_samples.py
Each case folder = one inbound email; every file follows schemas/extraction_document.schema.json.
"""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1] / "samples"


def f(value, conf, page=1, raw=None):
    return {"value": value, "confidence": conf, "page": page, "bbox": None, "raw_text": raw}


def doc(case_id, n, email, file_name, mime, lob, lob_c, bp, bp_c, dtype, dt_c, fields,
        page_range=None, segment_of=None):
    did = f"{case_id}-D{n:02d}"
    return did, {
        "schema_version": "1.0",
        "document_id": did,
        "case_id": case_id,
        "email": email,
        "source": {
            "file_name": file_name, "mime_type": mime, "page_range": page_range,
            "segment_of": segment_of,
            "evidence_uri": f"adls://fnol-landing/{case_id}/{file_name}",
        },
        "classification": {
            "line_of_business": lob, "lob_confidence": lob_c,
            "business_process": bp, "bp_confidence": bp_c,
            "document_type": dtype, "doc_type_confidence": dt_c,
        },
        "extraction": {"fields": fields},
        "processing": {"extracted_at": "2026-12-10T09:15:00Z", "model": "ACU-extract-v1"},
    }


def email(case_id, frm, subject, received="2026-12-10T09:02:11Z"):
    return {"message_id": f"<{case_id.lower()}@mail.example.com>", "thread_id": None,
            "from": frm, "subject": subject, "received_at": received}


cases = {}

# ---- Case 01: clean auto FNOL -> straight-through processing ----
c, e = "EM-1001", email("EM-1001", "ravi.kumar@example.com", "Accident claim - car hit at signal")
cases["case_01_auto_stp"] = [
    doc(c, 1, e, "ACORD2_loss_notice.pdf", "application/pdf", "AUTO", 0.99, "CLAIM", 0.99, "ACORD_2", 0.99, {
        "policy_number": f("PA-100245", 0.99), "insured_name": f("Ravi Kumar", 0.98),
        "insured_phone": f("+91 98450 11223", 0.97), "date_of_loss": f("12/02/2026", 0.98),
        "time_of_loss": f("18:40", 0.95), "loss_location": f("MG Road & Brigade Rd junction, Bengaluru", 0.96),
        "loss_description": f("Rear-ended by another car while stopped at a red signal", 0.96),
        "vehicle_vin": f("1HGCM82633A004352", 0.98), "vehicle_make_model": f("Honda City", 0.97),
        "driver_name": f("Ravi Kumar", 0.98), "agency_name": f("Trustline Insurance Agency", 0.95)}),
    doc(c, 2, e, "police_report_FIR_4471.pdf", "application/pdf", "AUTO", 0.95, "CLAIM", 0.97, "POLICE_REPORT", 0.97, {
        "police_report_number": f("FIR-4471/2026", 0.97), "date_of_loss": f("2026-12-02", 0.97),
        "loss_location": f("MG Road and Brigade Road junction, Bengaluru", 0.94),
        "driver_name": f("Ravi Kumar", 0.96), "vehicle_vin": f("1HGCM82633A004352", 0.93)}),
    doc(c, 3, e, "rear_bumper.jpg", "image/jpeg", "AUTO", 0.93, "CLAIM", 0.90, "VEHICLE_IMAGE", 0.98, {
        "damage_severity": f("moderate", 0.88), "damage_area": f("rear bumper, boot lid", 0.90),
        "vehicle_make_model": f("Honda City", 0.85)}),
    doc(c, 4, e, "email_body.txt", "text/plain", None, 0.0, "CLAIM", 0.92, "EMAIL_BODY", 1.0, {
        "reporter_name": f("Ravi Kumar", 0.95), "reporter_role": f("INSURED", 0.90),
        "insured_phone": f("9845011223", 0.90), "date_of_loss": f("2 Dec 2026", 0.85),
        "loss_description": f("My car was hit from behind at the signal on MG Road", 0.80)}),
]

# ---- Case 02: one email, Auto + GL (segmented PDF), dashcam mislabelled GL, phone missing ----
c, e = "EM-1002", email("EM-1002", "claims@lakeviewfoods.example.com",
                        "Incident at Indiranagar store - van and customer injury")
parent = "EM-1002-D01"
cases["case_02_auto_gl_mixed"] = [
    doc(c, 1, e, "incident_pack.pdf", "application/pdf", "AUTO", 0.98, "CLAIM", 0.98, "ACORD_2", 0.99, {
        "policy_number": f("PA-200310", 0.99), "insured_name": f("Lakeview Foods Pvt Ltd", 0.98),
        "date_of_loss": f("2026-12-06", 0.98), "loss_location": f("100 Ft Road, Indiranagar, Bengaluru", 0.97),
        "loss_description": f("Delivery van reversed into the store canopy while unloading", 0.96),
        "vehicle_vin": f("3FADP4BJ7FM123456", 0.97), "vehicle_make_model": f("Tata Ace", 0.96),
        "driver_name": f("Suresh Gowda", 0.97)}, page_range="1-4"),
    doc(c, 2, e, "incident_pack.pdf", "application/pdf", "GL", 0.97, "CLAIM", 0.98, "ACORD_3", 0.98, {
        "policy_number": f("GL-300871", 0.99), "insured_name": f("Lakeview Foods Pvt Ltd", 0.98),
        "date_of_loss": f("2026-12-06", 0.98), "loss_location": f("100 Ft Road, Indiranagar, Bengaluru", 0.97),
        "loss_description": f("Customer struck by falling canopy debris at store entrance", 0.96),
        "claimant_name": f("Anita Desai", 0.97), "injury_indicator": f(True, 0.98)},
        page_range="5-9", segment_of=parent),
    doc(c, 3, e, "police_report_FIR_5120.pdf", "application/pdf", "AUTO", 0.94, "CLAIM", 0.96, "POLICE_REPORT", 0.96, {
        "police_report_number": f("FIR-5120/2026", 0.96), "date_of_loss": f("06-12-2026", 0.96),
        "driver_name": f("Suresh Gowda", 0.95)}),
    doc(c, 4, e, "van_damage.jpg", "image/jpeg", "AUTO", 0.92, "CLAIM", 0.90, "VEHICLE_IMAGE", 0.97, {
        "damage_severity": f("minor", 0.86), "damage_area": f("rear tailgate", 0.88)}),
    doc(c, 5, e, "dashcam_clip.mp4", "video/mp4", "GL", 0.62, "CLAIM", 0.85, "DASHCAM_VIDEO", 0.95, {
        "event_summary": f("Van reverses and contacts canopy pole; debris falls near entrance", 0.82),
        "time_of_loss": f("10:12", 0.80)}),
    doc(c, 6, e, "medical_report_anita_desai.pdf", "application/pdf", "GL", 0.95, "CLAIM", 0.95, "MEDICAL_REPORT", 0.97, {
        "claimant_name": f("Anita Desai", 0.97), "injury_description": f("Laceration on left forearm, 6 stitches", 0.94),
        "treatment_provider": f("Manipal Hospital, Old Airport Rd", 0.95)}),
    doc(c, 7, e, "email_body.txt", "text/plain", None, 0.0, "CLAIM", 0.93, "EMAIL_BODY", 1.0, {
        "reporter_name": f("Priya Menon", 0.95), "reporter_role": f("INSURED_REP", 0.88),
        "loss_description": f("Our van hit the canopy and a customer got hurt", 0.80)}),
]

# ---- Case 03: auto FNOL where ACORD and police report disagree on date of loss -> CSR ----
c, e = "EM-1003", email("EM-1003", "agent@trustline.example.com", "FNOL - Meera Nair - PA-100777")
cases["case_03_auto_conflict"] = [
    doc(c, 1, e, "ACORD2.pdf", "application/pdf", "AUTO", 0.99, "CLAIM", 0.99, "ACORD_2", 0.99, {
        "policy_number": f("PA-100777", 0.99), "insured_name": f("Meera Nair", 0.98),
        "insured_phone": f("+91 99000 44556", 0.97), "date_of_loss": f("2026-12-02", 0.97),
        "loss_location": f("Outer Ring Road, Marathahalli, Bengaluru", 0.96),
        "loss_description": f("Side-swiped by a bus while changing lanes", 0.96),
        "vehicle_vin": f("2T1BURHE5JC012345", 0.97), "driver_name": f("Meera Nair", 0.97)}),
    doc(c, 2, e, "police_report.pdf", "application/pdf", "AUTO", 0.95, "CLAIM", 0.96, "POLICE_REPORT", 0.97, {
        "police_report_number": f("FIR-6031/2026", 0.97), "date_of_loss": f("2026-12-03", 0.96),
        "driver_name": f("Meera Nair", 0.96)}),
    doc(c, 3, e, "email_body.txt", "text/plain", None, 0.0, "CLAIM", 0.94, "EMAIL_BODY", 1.0, {
        "reporter_name": f("Karthik S", 0.95), "reporter_role": f("AGENT", 0.93)}),
]

# ---- Case 04: a new-business submission that landed in the claims inbox -> routed out ----
c, e = "EM-1004", email("EM-1004", "broker@shieldbrokers.example.com", "Renewal quote request - Lakeview Foods GL")
cases["case_04_submission"] = [
    doc(c, 1, e, "ACORD125.pdf", "application/pdf", "GL", 0.90, "SUBMISSION", 0.98, "ACORD_125", 0.98, {
        "insured_name": f("Lakeview Foods Pvt Ltd", 0.97), "proposed_effective_date": f("2027-01-01", 0.96)}),
    doc(c, 2, e, "ACORD126.pdf", "application/pdf", "GL", 0.96, "SUBMISSION", 0.97, "ACORD_126", 0.97, {
        "general_aggregate_limit": f("20000000", 0.95)}),
    doc(c, 3, e, "loss_run_2023_2026.xlsx", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "GL", 0.88, "SUBMISSION", 0.93, "LOSS_RUN", 0.96, {"total_incurred": f("185000", 0.93)}),
    doc(c, 4, e, "email_body.txt", "text/plain", None, 0.0, "SUBMISSION", 0.90, "EMAIL_BODY", 1.0, {
        "reporter_name": f("Neha Kapoor", 0.95), "reporter_role": f("BROKER", 0.94)}),
]

# ---- Case 05: duplicate of a claim already in Guidewire ----
c, e = "EM-1005", email("EM-1005", "arjun.rao@example.com", "Re: my accident on 20 Nov")
cases["case_05_duplicate"] = [
    doc(c, 1, e, "ACORD2.pdf", "application/pdf", "AUTO", 0.99, "CLAIM", 0.99, "ACORD_2", 0.99, {
        "policy_number": f("PA-400512", 0.99), "insured_name": f("Arjun Rao", 0.98),
        "insured_phone": f("+91 98860 77881", 0.97), "date_of_loss": f("2026-11-20", 0.98),
        "loss_location": f("Hosur Road, Electronic City", 0.96),
        "loss_description": f("Two-wheeler collided with car door", 0.96),
        "vehicle_vin": f("MA3EWDE1S00123456", 0.97), "driver_name": f("Arjun Rao", 0.97)}),
    doc(c, 2, e, "email_body.txt", "text/plain", None, 0.0, "CLAIM", 0.90, "EMAIL_BODY", 1.0, {
        "reporter_name": f("Arjun Rao", 0.95), "reporter_role": f("INSURED", 0.92)}),
]

# ---- Case 06: blurry scan -> low confidence on phone and VIN -> enrichment confirms -> STP ----
c, e = "EM-1006", email("EM-1006", "farhan@example.com", "Claim for scratch damage in parking")
cases["case_06_low_confidence"] = [
    doc(c, 1, e, "ACORD2_scan.pdf", "application/pdf", "AUTO", 0.97, "CLAIM", 0.98, "ACORD_2", 0.97, {
        "policy_number": f("PA-100888", 0.98), "insured_name": f("Farhan Ali", 0.97),
        "insured_phone": f("97420 55667", 0.81), "date_of_loss": f("2026-12-05", 0.97),
        "loss_location": f("Phoenix Mall parking, Whitefield", 0.96),
        "loss_description": f("Car scratched by a reversing vehicle in the parking lot", 0.95),
        "vehicle_vin": f("MALBM51BLAM123456", 0.88), "driver_name": f("Farhan Ali", 0.96)}),
    doc(c, 2, e, "email_body.txt", "text/plain", None, 0.0, "CLAIM", 0.92, "EMAIL_BODY", 1.0, {
        "reporter_name": f("Farhan Ali", 0.95), "reporter_role": f("INSURED", 0.92)}),
]

if __name__ == "__main__":
    for case, docs in cases.items():
        d = ROOT / case
        d.mkdir(parents=True, exist_ok=True)
        for did, body in docs:
            (d / f"{did}.json").write_text(json.dumps(body, indent=2) + "\n")
        print(case, len(docs), "documents")
