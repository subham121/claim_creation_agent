"""Reconciliation agent (WBS 4.x).

Turns N per-document JSONs into one golden claim per LOB:
  1. business-process vote (claim vs submission)
  2. LOB bucketing + sanity check (e.g. dashcam tagged GL while the case has an Auto anchor)
  3. per-field merge using the precedence matrix, with conflicts surfaced (never silently picked)
  4. optional LLM tie-breaker for conflicts (bounded, must cite a candidate)
"""
from __future__ import annotations

from collections import defaultdict

from .. import config
from ..llm import TieBreaker, NoopTieBreaker
from ..models import Candidate, Conflict, ExtractionDocument, GoldenClaim, GoldenField
from ..normalize import comparable, normalize


# ---------------- 1. business process ----------------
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


def build_golden(case_id: str, lob: str, docs: list[ExtractionDocument],
                 tie_breaker: TieBreaker | None = None) -> GoldenClaim:
    tie_breaker = tie_breaker or NoopTieBreaker()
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
            if decided is not None:                   # LLM picked one candidate, with a citation
                gf = GoldenField(value=decided.value, confidence=decided.confidence,
                                 chosen_by=f"tie_breaker:{decided.source}", candidates=cands)
                golden.notes.append(f"{name}: conflict resolved by tie-breaker -> {decided.source}")
            else:
                golden.conflicts.append(conflict)
        golden.fields[name] = gf
    return golden


def reconcile(case_id: str, docs: list[ExtractionDocument],
              tie_breaker: TieBreaker | None = None) -> tuple[list[GoldenClaim], list[str]]:
    buckets, notes = bucket_by_lob(docs)
    goldens = [build_golden(case_id, lob, bdocs, tie_breaker) for lob, bdocs in sorted(buckets.items())]
    keys = [g.claim_key for g in goldens]
    for g in goldens:
        g.siblings = [k for k in keys if k != g.claim_key]
        g.notes = notes + g.notes
    return goldens, notes
