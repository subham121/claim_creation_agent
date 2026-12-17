"""Validation agent (WBS 5.x). Design: docs/PIPELINE_DESIGN.md §5.

Reads the reconciled (golden) claim from the state and runs a fixed list of checks. Each check takes only
the fields it needs (integrations/contracts.py), calls its API if it has one, and returns a CheckResult:
PASS / FAIL / SKIPPED / ERROR, a reason code, and hints that tell the enrichment agent what could fix it.

    REQUIRED_FIELDS      minimum attributes for the LOB present            -> MISSING_FIELD hints
    DATA_QUALITY         date valid and not in the future, VIN format       -> INVALID_FORMAT hints
    POLICY_VERIFICATION  policy exists, right LOB, active, loss in period   (policy API)
    DUPLICATE_SEARCH     no claim already open for policy + date of loss    (claims search API)
    CONFLICTS            no open disagreement between documents
    STP                  confidence >= 95%, email-only share < 50%, no triage flags
                                                                           -> LOW_CONFIDENCE / EMAIL_ONLY hints

The verdict is derived from all results (hard stops first). The agent never creates the claim: on PASS the
orchestrator routes the claim to the claim-creation agent.
"""
from __future__ import annotations

import re

from .. import config
from ..integrations.clients import ClaimsSearchAPI, PolicyAPI
from ..integrations.contracts import (DuplicateSearchRequest, DuplicateSearchResponse, PolicyVerificationRequest,
                                      PolicyVerificationResponse)
from ..models import CheckResult, GoldenClaim, Hint, ValidationResult, Verdict
from ..normalize import is_future
from ..observability import log_step
from . import stp_gate

VIN_RE = re.compile(r"^[A-HJ-NPR-Z0-9]{17}$")      # 17 chars, no I/O/Q


def _hint(code: str, field: str, g: GoldenClaim, detail: str = "", retryable: bool | None = None) -> Hint:
    keys = {k: g.value(k) for k in ("policy_number", "insured_name", "vehicle_vin") if g.value(k)}
    return Hint(code=code, field=field, detail=detail, lookup_keys=keys,
                retryable=(field in config.ENRICHABLE_FIELDS) if retryable is None else retryable)


# ------------------------------------------------------------------ checks
@log_step(kind="helper")
def missing_required(g: GoldenClaim) -> list[str]:
    return [f for f in config.REQUIRED_FIELDS[g.lob] if g.value(f) in (None, "", [])]


@log_step(kind="check")
def check_required(g: GoldenClaim) -> CheckResult:
    missing = missing_required(g)
    if not missing:
        return CheckResult(check="REQUIRED_FIELDS", status="PASS",
                           message=f"all {len(config.REQUIRED_FIELDS[g.lob])} minimum {g.lob} attributes present")
    return CheckResult(check="REQUIRED_FIELDS", status="FAIL", code="MISSING_FIELD", fields=missing,
                       message=f"missing minimum attributes: {', '.join(missing)}",
                       hints=[_hint("MISSING_FIELD", f, g) for f in missing])


@log_step(kind="helper")
def data_quality(g: GoldenClaim) -> list[str]:
    return [m for m, _ in _quality(g)]


def _quality(g: GoldenClaim) -> list[tuple[str, Hint | None]]:
    issues: list[tuple[str, Hint | None]] = []
    dol = g.value("date_of_loss")
    if dol and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", str(dol)):
        issues.append((f"date_of_loss not a valid date: {dol!r}", None))
    elif dol and is_future(dol):
        issues.append((f"date_of_loss {dol} is in the future", None))
    vin = g.value("vehicle_vin")
    if g.lob == "AUTO" and vin and not VIN_RE.match(str(vin)):
        issues.append((f"vehicle_vin {vin!r} is not a valid 17-character VIN",
                       _hint("INVALID_FORMAT", "vehicle_vin", g, f"{vin!r} is not a VIN")))
    return issues


@log_step(kind="check")
def check_quality(g: GoldenClaim) -> CheckResult:
    issues = _quality(g)
    if not issues:
        return CheckResult(check="DATA_QUALITY", status="PASS")
    hard = [m for m, h in issues if h is None]
    return CheckResult(check="DATA_QUALITY", status="FAIL", code="INVALID_DATA" if hard else "INVALID_FORMAT",
                       message="; ".join(m for m, _ in issues),
                       fields=[h.field for _, h in issues if h] or ["date_of_loss"],
                       hints=[h for _, h in issues if h])


@log_step(kind="helper")
def policy_check(g: GoldenClaim, policy: dict | None) -> list[str]:
    pn, dol = g.value("policy_number"), g.value("date_of_loss")
    if policy is None:
        return [f"policy {pn} not found"]
    p = PolicyVerificationResponse.model_validate(policy)
    issues = []
    if p.lob != g.lob:
        issues.append(f"policy {pn} is {p.lob}, claim is {g.lob}")
    if p.status != "ACTIVE":
        issues.append(f"policy {pn} status {p.status}")
    if dol and not p.in_force(dol):
        issues.append(f"date_of_loss {dol} outside policy period {p.effective}..{p.expiry}")
    return issues


@log_step(kind="check")
def check_policy(g: GoldenClaim, api: PolicyAPI) -> CheckResult:
    if PolicyVerificationRequest.missing_inputs(g):
        return CheckResult(check="POLICY_VERIFICATION", status="SKIPPED", code="MISSING_INPUT",
                           fields=["policy_number"], message="no policy number to verify")
    req = PolicyVerificationRequest.from_golden(g)
    raw = api.get(req.policy_number)
    issues = policy_check(g, raw)
    code = None if not issues else ("POLICY_NOT_FOUND" if raw is None else "POLICY_INVALID")
    return CheckResult(check="POLICY_VERIFICATION", status="FAIL" if issues else "PASS", code=code,
                       message="; ".join(issues) or "policy active; loss inside the policy period",
                       fields=["policy_number"] if issues else [], request=req.model_dump(),
                       response=PolicyVerificationResponse.model_validate(raw).model_dump() if raw else None)


@log_step(kind="check")
def check_duplicate(g: GoldenClaim, api: ClaimsSearchAPI) -> CheckResult:
    if DuplicateSearchRequest.missing_inputs(g):
        return CheckResult(check="DUPLICATE_SEARCH", status="SKIPPED", code="MISSING_INPUT",
                           message="needs policy number and date of loss")
    req = DuplicateSearchRequest.from_golden(g)
    res = DuplicateSearchResponse(matches=api.find(req.policy_number, req.date_of_loss))
    if not res.matches:
        return CheckResult(check="DUPLICATE_SEARCH", status="PASS", message="no existing claim",
                           request=req.model_dump(), response=res.model_dump())
    first = res.matches[0].claim_number
    return CheckResult(check="DUPLICATE_SEARCH", status="FAIL", code="DUPLICATE",
                       message=f"existing claim {first} for {req.policy_number} on {req.date_of_loss}",
                       request=req.model_dump(), response=res.model_dump())


@log_step(kind="check")
def check_conflicts(g: GoldenClaim) -> CheckResult:
    if not g.conflicts:
        return CheckResult(check="CONFLICTS", status="PASS")
    return CheckResult(check="CONFLICTS", status="FAIL", code="CONFLICT", fields=[c.field for c in g.conflicts],
                       message="; ".join(f"conflict on {c.field}: {c.note}" for c in g.conflicts),
                       hints=[_hint("CONFLICT", c.field, g, c.note, retryable=False) for c in g.conflicts])


@log_step(kind="check")
def check_stp(g: GoldenClaim) -> CheckResult:
    stp = stp_gate.evaluate(g)
    if stp.passed:
        return CheckResult(check="STP", status="PASS",
                           message=f"min confidence {stp.min_confidence}, email-only {stp.email_only_share:.0%}")
    hints = [_hint("LOW_CONFIDENCE", f, g, f"confidence {g.fields[f].confidence}", retryable=True)
             for f in stp.low_confidence_fields]
    hints += [_hint("EMAIL_ONLY", f, g, "only the email body supports it", retryable=True)
              for f in stp.email_only_fields if f not in stp.low_confidence_fields]
    code = "TRIAGE" if stp.triage_flags else ("CONFLICT" if g.conflicts else "LOW_CONFIDENCE")
    return CheckResult(check="STP", status="FAIL", code=code, message="; ".join(stp.failed_checks),
                       fields=stp.triage_flags or [h.field for h in hints], hints=[] if stp.triage_flags else hints)


# ------------------------------------------------------------------ verdict
@log_step(kind="helper")
def validate(g: GoldenClaim, policy_client: PolicyAPI, claims_client: ClaimsSearchAPI) -> ValidationResult:
    """Run every check and derive the verdict. Hard stops win: INVALID > DUPLICATE > CONFLICT >
    MISSING_REQUIRED (incl. bad formats enrichment may fix) > TRIAGE / LOW_CONFIDENCE (STP) > PASS."""
    checks = [check_required(g), check_quality(g)]
    date_disputed = "date_of_loss" in {c.field for c in g.conflicts}
    if not date_disputed:
        checks.append(check_policy(g, policy_client))
        checks.append(check_duplicate(g, claims_client))
    checks.append(check_conflicts(g))
    by = {c.check: c for c in checks}
    failed = [c for c in checks if c.status == "FAIL"]

    def result(verdict: Verdict, cs: list[CheckResult], **kw) -> ValidationResult:
        hints = [h for c in cs for h in c.hints]
        fallback = kw.pop("missing", [])
        missing = list(dict.fromkeys(h.field for h in hints if h.code != "CONFLICT")) or fallback
        return ValidationResult(verdict=verdict, checks=checks, hints=hints, missing=missing,
                                reasons=[c.message for c in cs], **kw)

    pol, qual = by.get("POLICY_VERIFICATION"), by["DATA_QUALITY"]
    if (pol and pol.status == "FAIL") or (qual.status == "FAIL" and qual.code == "INVALID_DATA"):
        return result(Verdict.INVALID, [c for c in (pol, qual) if c and c.status == "FAIL"])
    dup = by.get("DUPLICATE_SEARCH")
    if dup and dup.status == "FAIL":
        return result(Verdict.DUPLICATE, [dup], duplicate_of=dup.response["matches"][0]["claim_number"])
    if by["CONFLICTS"].status == "FAIL":
        return result(Verdict.CONFLICT, [by["CONFLICTS"]])
    needs_data = [c for c in failed if c.check in ("REQUIRED_FIELDS", "DATA_QUALITY")]
    if needs_data:
        return result(Verdict.MISSING_REQUIRED, needs_data)

    stp = check_stp(g)
    checks.append(stp)
    if stp.status == "FAIL":
        verdict = {"TRIAGE": Verdict.TRIAGE_REQUIRED, "CONFLICT": Verdict.CONFLICT}.get(stp.code,
                                                                                         Verdict.LOW_CONFIDENCE)
        return result(verdict, [stp], missing=stp.fields)
    return ValidationResult(verdict=Verdict.PASS, checks=checks,
                            reasons=[f"all {len(config.REQUIRED_FIELDS[g.lob])} minimum {g.lob} attributes present; "
                                     "policy active; no duplicate; STP rules met"])


def run(g: GoldenClaim, policy_client: PolicyAPI, claims_client: ClaimsSearchAPI) -> tuple[ValidationResult, list[str]]:
    """The validation agent's turn. Returns (result, notes)."""
    res = validate(g, policy_client, claims_client)
    notes = [f"{c.check} {c.status}" + (f" ({c.code})" if c.code else "") for c in res.checks]
    notes.append(f"verdict {res.verdict.value}: {'; '.join(res.reasons)}")
    if res.hints:
        notes.append("hints for enrichment: " + ", ".join(f"{h.code}:{h.field}" + ("" if h.retryable else " (no fix)")
                                                           for h in res.hints))
    return res, notes
