"""Validation agent (WBS 5.x).

Receives a reconciled golden claim from the orchestrator and either:
  * passes it: all rules + STP rules hold -> calls the middleware (Kong -> Guidewire) to create the claim, or
  * fails it: reports a verdict, the fields enrichment should work on, and reasons back to the orchestrator.
"""
from __future__ import annotations

import re

from .. import config
from ..integrations.clients import ClaimsSearchClient, GuidewireClient, PolicyClient, UpstreamError
from ..integrations.guidewire_mapper import to_guidewire
from ..models import GoldenClaim, ValidationResult, Verdict
from ..normalize import is_future
from . import stp_gate
from ..observability import log_step

VIN_RE = re.compile(r"^[A-HJ-NPR-Z0-9]{17}$")      # 17 chars, no I/O/Q


@log_step(kind="helper")
def missing_required(g: GoldenClaim) -> list[str]:
    return [f for f in config.REQUIRED_FIELDS[g.lob] if g.value(f) in (None, "", [])]


@log_step(kind="helper")
def data_quality(g: GoldenClaim) -> list[str]:
    issues = []
    dol = g.value("date_of_loss")
    if dol and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(dol)):
        issues.append(f"date_of_loss not a valid date: {dol!r}")
    elif dol and is_future(dol):
        issues.append(f"date_of_loss {dol} is in the future")
    vin = g.value("vehicle_vin")
    if g.lob == "AUTO" and vin and not VIN_RE.match(str(vin)):
        issues.append(f"vehicle_vin {vin!r} is not a valid 17-character VIN")
    return issues


@log_step(kind="helper")
def policy_check(g: GoldenClaim, policy: dict | None) -> list[str]:
    pn, dol = g.value("policy_number"), g.value("date_of_loss")
    if policy is None:
        return [f"policy {pn} not found"]
    issues = []
    if policy["lob"] != g.lob:
        issues.append(f"policy {pn} is {policy['lob']}, claim is {g.lob}")
    if policy["status"] != "ACTIVE":
        issues.append(f"policy {pn} status {policy['status']}")
    if dol and not (policy["effective"] <= dol <= policy["expiry"]):
        issues.append(f"date_of_loss {dol} outside policy period {policy['effective']}..{policy['expiry']}")
    return issues


@log_step(kind="helper")
def validate(g: GoldenClaim, policy_client: PolicyClient, claims_client: ClaimsSearchClient) -> ValidationResult:
    """Business rules only (no STP, no side effects). Hard stops first, then conflicts, then completeness."""
    pn, dol = g.value("policy_number"), g.value("date_of_loss")
    if pn and dol and "date_of_loss" not in {c.field for c in g.conflicts}:
        invalid = policy_check(g, policy_client.get(pn)) + data_quality(g)
        if invalid:
            return ValidationResult(verdict=Verdict.INVALID, reasons=invalid)
        dupes = claims_client.find(pn, dol)
        if dupes:
            return ValidationResult(verdict=Verdict.DUPLICATE, duplicate_of=dupes[0]["claim_number"],
                                    reasons=[f"existing claim {dupes[0]['claim_number']} for {pn} on {dol}"])
    if g.conflicts:
        return ValidationResult(verdict=Verdict.CONFLICT,
                                reasons=[f"conflict on {c.field}: {c.note}" for c in g.conflicts])
    missing = missing_required(g)
    if missing:
        return ValidationResult(verdict=Verdict.MISSING_REQUIRED, missing=missing,
                                reasons=[f"missing minimum attributes: {', '.join(missing)}"])
    return ValidationResult(verdict=Verdict.PASS,
                            reasons=[f"all {len(config.REQUIRED_FIELDS[g.lob])} minimum {g.lob} attributes present; "
                                     "policy active; no duplicate"])


def run(g: GoldenClaim, policy_client: PolicyClient, claims_client: ClaimsSearchClient,
        middleware: GuidewireClient) -> tuple[ValidationResult, dict | None, list[str]]:
    """The validation agent's full turn. Returns (result, created_claim | None, notes)."""
    res = validate(g, policy_client, claims_client)
    notes = [f"rules -> {res.verdict.value}: {'; '.join(res.reasons)}"]
    if res.verdict != Verdict.PASS:
        return res, None, notes

    stp = stp_gate.evaluate(g)
    notes.append(f"STP -> {'pass' if stp.passed else 'fail'} (min conf {stp.min_confidence}, "
                 f"email-only {stp.email_only_share:.0%})")
    if not stp.passed:
        if stp.triage_flags:
            return ValidationResult(verdict=Verdict.TRIAGE_REQUIRED, reasons=stp.failed_checks), None, notes
        if g.conflicts:
            return ValidationResult(verdict=Verdict.CONFLICT, reasons=stp.failed_checks), None, notes
        to_confirm = sorted(set(stp.low_confidence_fields) | set(stp.email_only_fields))
        return ValidationResult(verdict=Verdict.LOW_CONFIDENCE, missing=to_confirm,
                                reasons=stp.failed_checks), None, notes

    try:   # validation passed -> the validation agent triggers claim creation through the middleware
        created = middleware.create_claim(idempotency_key=g.claim_key, body=to_guidewire(g))
    except UpstreamError as e:
        return ValidationResult(verdict=Verdict.CREATE_FAILED, reasons=[str(e)]), None, notes
    extra = f" (recovered after {created['recovered_after']})" if created.get("recovered_after") else ""
    notes.append(f"middleware -> Guidewire claim {created['claim_number']}{extra}")
    return res, created, notes
