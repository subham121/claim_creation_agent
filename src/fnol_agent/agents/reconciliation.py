"""Reconciliation agent (WBS 4.x).

Turns N per-document JSONs into one golden claim per LOB:
  1. business-process vote (claim vs submission)
  2. LOB bucketing + sanity check (e.g. dashcam tagged GL while the case has an Auto anchor)
  3. per-field merge using the precedence matrix, with conflicts surfaced (never silently picked)
  4. Azure OpenAI tie-breaker for conflicts (bounded, must pick a cited candidate). For a minimum
     attribute the pick is only a recommendation for the CSR; for other fields it resolves the conflict.
  5. Azure OpenAI free-text triage: injury / fatality / attorney signals with verified quotes
"""
from __future__ import annotations

from collections import defaultdict

from .. import config
from ..llm import NoopReasoner, Reasoner
from ..models import Candidate, Conflict, ExtractionDocument, GoldenClaim, GoldenField
from ..normalize import comparable, normalize
from ..observability import log_step


# ---------------- 1. business process ----------------
@log_step(kind="helper")
def decide_business_process(docs: list[ExtractionDocument]) -> tuple[str, list[str]]:
    """Weighted vote; anchor documents (ACORD claim/submission forms) count double."""
    score = defaultdict(float)
    for d in docs:
        c = d.classification
        weight = 2.0 if c.document_type in config.CLAIM_ANCHORS | config.SUBMISSION_ANCHORS else 1.0
        score[c.business_process] += weight * c.bp_confidence
    decision = max(score, key=score.get) if score else "UNKNOWN"
    return decision, [f"business process vote: { {k: round(v, 2) for k, v in score.items()} } -> {decision}"]


# ---------------- 2. LOB buckets ----------------
@log_step(kind="helper")
def bucket_by_lob(docs: list[ExtractionDocument]) -> tuple[dict[str, list[ExtractionDocument]], list[str]]:
    notes: list[str] = []
    anchors = {config.LOB_ANCHORS[d.classification.document_type]
               for d in docs if d.classification.document_type in config.LOB_ANCHORS}
    buckets: dict[str, list[ExtractionDocument]] = defaultdict(list)
    shared: list[ExtractionDocument] = []
    for d in docs:
        lob = d.classification.line_of_business
        dtype = d.classification.document_type
        if lob is None:
            shared.append(d)                         # e.g. email body: context for every LOB
            continue
        # Sanity check: vehicle evidence belongs with the Auto claim if one exists in this email
        if dtype in config.VEHICLE_EVIDENCE and lob != "AUTO" and "AUTO" in anchors:
            notes.append(f"{d.document_id}: {dtype} tagged {lob} "
                         f"(conf {d.classification.lob_confidence}) moved to AUTO (vehicle evidence + Auto anchor)")
            lob = "AUTO"
        buckets[lob].append(d)
    if not buckets and shared:
        notes.append("no LOB-tagged documents; cannot build a claim")
    for lob in list(buckets):
        buckets[lob].extend(shared)
    return dict(buckets), notes


# ---------------- 3. merge ----------------
def _priority(field: str, source: str) -> int:
    order = config.FIELD_PRIORITY_OVERRIDES.get(field, []) + config.DEFAULT_PRIORITY
    return order.index(source) if source in order else len(order)


def merge_field(field: str, cands: list[Candidate]) -> tuple[GoldenField, Conflict | None]:
    groups: dict[object, list[Candidate]] = defaultdict(list)
    for c in cands:
        groups[comparable(field, c.value)].append(c)

    def best(cs: list[Candidate]) -> Candidate:
        return sorted(cs, key=lambda c: (_priority(field, c.source), -c.confidence))[0]

    if len(groups) == 1:
        top = best(cands)
        return GoldenField(value=top.value, confidence=max(c.confidence for c in cands),
                           chosen_by="agreement" if len(cands) > 1 else "single_source",
                           candidates=cands), None

    ranked = sorted(groups.values(), key=lambda cs: (_priority(field, best(cs).source), -best(cs).confidence))
    winner, rivals = best(ranked[0]), [best(g) for g in ranked[1:]]
    strong_rivals = [] if field in config.FREE_TEXT_FIELDS else [
        r for r in rivals if r.confidence >= config.CONFLICT_MIN_CONFIDENCE and r.source != "EMAIL_BODY"]
    if strong_rivals:
        gf = GoldenField(value=winner.value, confidence=winner.confidence, status="conflict",
                         chosen_by="unresolved", candidates=cands)
        return gf, Conflict(field=field, candidates=[winner, *strong_rivals],
                            note=f"{winner.source} says {winner.value!r}, "
                                 + ", ".join(f"{r.source} says {r.value!r}" for r in strong_rivals))
    return GoldenField(value=winner.value, confidence=winner.confidence, chosen_by="source_priority",
                       candidates=cands), None


@log_step(kind="helper")
def build_golden(case_id: str, lob: str, docs: list[ExtractionDocument],
                 tie_breaker: Reasoner | None = None) -> GoldenClaim:
    tie_breaker = tie_breaker or NoopReasoner()
    per_field: dict[str, list[Candidate]] = defaultdict(list)
    for d in docs:
        for name, fv in d.extraction.fields.items():
            per_field[name].append(Candidate(
                value=normalize(name, fv.value), source=d.classification.document_type,
                document_id=d.document_id, confidence=fv.confidence, page=fv.page,
                evidence_uri=d.source.evidence_uri))
    golden = GoldenClaim(case_id=case_id, lob=lob, document_ids=[d.document_id for d in docs])
    for name, cands in sorted(per_field.items()):
        gf, conflict = merge_field(name, cands)
        if conflict:
            decided = tie_breaker.resolve(name, conflict, golden)
            if decided is not None and name not in config.REQUIRED_FIELDS.get(lob, []):
                gf = GoldenField(value=decided.value, confidence=decided.confidence,
                                 chosen_by=f"tie_breaker:{decided.source}", candidates=cands)
                golden.notes.append(f"{name}: conflict resolved by tie-breaker -> {decided.source}")
            else:
                if decided is not None:               # minimum attribute: the CSR decides, with the hint
                    conflict.recommended = decided
                    golden.notes.append(f"{name}: tie-breaker recommends {decided.source}; left for CSR")
                golden.conflicts.append(conflict)
        golden.fields[name] = gf
    return golden


@log_step(kind="helper")
def reconcile(case_id: str, docs: list[ExtractionDocument],
              tie_breaker: Reasoner | None = None) -> tuple[list[GoldenClaim], list[str]]:
    reasoner = tie_breaker or NoopReasoner()
    buckets, notes = bucket_by_lob(docs)
    goldens = [build_golden(case_id, lob, bdocs, reasoner) for lob, bdocs in sorted(buckets.items())]
    keys = [g.claim_key for g in goldens]
    for g in goldens:
        g.siblings = [k for k in keys if k != g.claim_key]
        g.notes = notes + g.notes
        g.text_findings = reasoner.triage_text(g)
        for f in g.text_findings:
            notes.append(f"{g.claim_key}: text analysis found {f.flag} in {f.document_id} ({f.evidence!r})")
    return goldens, notes
