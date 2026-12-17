"""STP rules (WBS 7.1), used by the validation agent before it calls the middleware.
Team rules: minimum attributes, confidence >= 95%, email-body share < 50%; plus no conflicts, no triage flags."""
from __future__ import annotations

from .. import config
from ..models import GoldenClaim, StpResult
from ..observability import log_step


@log_step(kind="helper")
def evaluate(g: GoldenClaim) -> StpResult:
    req = config.REQUIRED_FIELDS[g.lob]
    failed: list[str] = []
    present = [f for f in req if g.value(f) not in (None, "")]
    if len(present) < len(req):
        failed.append(f"missing required: {sorted(set(req) - set(present))}")

    confs = {f: g.fields[f].confidence for f in present}
    low = [f for f, c in confs.items() if c < config.STP_MIN_FIELD_CONFIDENCE]
    if low:
        failed.append(f"confidence below {config.STP_MIN_FIELD_CONFIDENCE:.0%}: "
                      + ", ".join(f"{f}={confs[f]}" for f in low))
    min_conf = min(confs.values()) if confs else 0.0

    email_only = [f for f in present if g.fields[f].sources == {"EMAIL_BODY"}]
    share = len(email_only) / len(req)
    if share >= config.EMAIL_ONLY_MAX_SHARE:
        failed.append(f"{share:.0%} of required fields come only from the email body: {email_only}")
    else:
        email_only = []                      # under the limit: nothing to fix

    if g.conflicts:
        failed.append(f"open conflicts: {[c.field for c in g.conflicts]}")
    flags = sorted({f for f in config.TRIAGE_FLAG_FIELDS if g.value(f) is True}
                   | {t.flag for t in g.text_findings if t.flag in config.TRIAGE_FLAG_FIELDS})
    if flags:
        failed.append(f"triage flags set: {flags}")
    return StpResult(passed=not failed, min_confidence=round(min_conf, 3), email_only_share=round(share, 3),
                     failed_checks=failed, low_confidence_fields=low, email_only_fields=email_only,
                     triage_flags=flags)
