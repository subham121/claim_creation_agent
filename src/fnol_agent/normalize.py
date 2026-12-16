"""Normalisation (WBS 4.1): removes false conflicts caused purely by formatting."""
import re
from datetime import date
from typing import Any

from dateutil import parser as dtparser

DATE_FIELDS = {"date_of_loss", "proposed_effective_date"}
PHONE_FIELDS = {"insured_phone", "reporter_phone", "claimant_phone"}
UPPER_ID_FIELDS = {"policy_number", "vehicle_vin", "police_report_number"}
NAME_FIELDS = {"insured_name", "driver_name", "claimant_name", "reporter_name", "agency_name"}


def normalize_date(v: str) -> str:
    s = str(v).strip()
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        return s
    # (ASSUMPTION) US month-first for slashes (ACORD convention), day-first for dashes/dots (Indian docs).
    dayfirst = "-" in s or "." in s
    return dtparser.parse(s, dayfirst=dayfirst).date().isoformat()


def normalize_phone(v: str) -> str:
    digits = re.sub(r"\D", "", str(v))
    if len(digits) == 10:
        digits = "91" + digits                 # (ASSUMPTION) India default country code
    return "+" + digits


def normalize(field: str, value: Any) -> Any:
    if value is None or isinstance(value, bool):
        return value
    try:
        if field in DATE_FIELDS:
            return normalize_date(value)
        if field in PHONE_FIELDS:
            return normalize_phone(value)
    except (ValueError, OverflowError):
        return value                           # keep as-is; validation will flag it
    if field in UPPER_ID_FIELDS:
        return re.sub(r"\s+", "", str(value)).upper()
    if field in NAME_FIELDS:
        return " ".join(str(value).split())
    if isinstance(value, str):
        return " ".join(value.split())
    return value


def comparable(field: str, value: Any) -> Any:
    """Key used to decide whether two candidates 'agree'."""
    v = normalize(field, value)
    if isinstance(v, str) and field not in DATE_FIELDS | PHONE_FIELDS | UPPER_ID_FIELDS:
        return re.sub(r"[^a-z0-9]", "", v.lower())
    return v


def is_future(iso_date: str) -> bool:
    try:
        return date.fromisoformat(iso_date) > date.today()
    except ValueError:
        return False
