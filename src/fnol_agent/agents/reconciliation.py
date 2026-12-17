"""Reconciliation agent (WBS 4.x). Design: docs/PIPELINE_DESIGN.md §4.

Turns N per-document extraction JSONs (same schema, different data) into one golden claim per claim:

  1. business process vote (claim vs submission), anchor forms count double
  2. grouping
     a. by LOB: each document's LOB tag; a weak tag (< LOB_MIN_CONFIDENCE) or none makes it shared context
        for every claim (e.g. the email body); vehicle evidence follows the Auto claim if there is one
     b. by claim identity inside a LOB: two ACORD claim forms with a different policy / date of loss / VIN
        are two claims (AUTO, AUTO-2); a supporting document joins the claim whose identity it matches,
        or every claim of that LOB when it matches none
  3. per-field merge
     * values are normalised, then grouped when they mean the same thing (dates in 3 formats = 1 value)
     * values below MIN_CANDIDATE_CONFIDENCE are dropped as noise
     * the winner is picked by the configured strategy:
         priority_first: document-type priority (DEFAULT_PRIORITY, FIELD_PRIORITY_OVERRIDES), then confidence
         weighted_score: sum over agreeing documents of PRIORITY_DECAY**rank x confidence x classification conf.
     * a differing value from a strong, non-email source is a CONFLICT, never silently overruled
       (free-text fields excepted: different wording is not a disagreement)
  4. Azure OpenAI tie-breaker for conflicts: must pick a cited candidate. On a minimum attribute it is only a
     recommendation for the CSR; on other fields it resolves the conflict.
  5. Azure OpenAI free-text triage: injury / fatality / attorney signals with verified quotes.

The agent only computes. Persisting the golden JSON (reconciled_claims container) and handing control back
to the orchestrator are done by the graph (graphs/orchestration.py), not by this module.
"""
from __future__ import annotations

from collections import defaultdict
from typing import Any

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


# ---------------- 2a. LOB buckets ----------------
@log_step(kind="helper")
def bucket_by_lob(docs: list[ExtractionDocument]) -> tuple[dict[str, list[ExtractionDocument]], list[str]]:
    notes: list[str] = []
    anchors = {config.LOB_ANCHORS[d.classification.document_type]
               for d in docs if d.classification.document_type in config.LOB_ANCHORS}
    buckets: dict[str, list[ExtractionDocument]] = defaultdict(list)
    shared: list[ExtractionDocument] = []
    for d in docs:
        c = d.classification
        lob, dtype = c.line_of_business, c.document_type
        if lob is None or (c.lob_confidence < config.LOB_MIN_CONFIDENCE and dtype not in config.LOB_ANCHORS):
            if lob is not None:
                notes.append(f"{d.document_id}: {dtype} LOB tag {lob} too weak ({c.lob_confidence}); shared context")
            shared.append(d)                         # e.g. email body: context for every LOB
            continue
        # Sanity check: vehicle evidence belongs with the Auto claim if one exists in this email
        if dtype in config.VEHICLE_EVIDENCE and lob != "AUTO" and "AUTO" in anchors:
            notes.append(f"{d.document_id}: {dtype} tagged {lob} "
                         f"(conf {c.lob_confidence}) moved to AUTO (vehicle evidence + Auto anchor)")
            lob = "AUTO"
        buckets[lob].append(d)
    if not buckets and shared:
        notes.append("no LOB-tagged documents; cannot build a claim")
    for lob in list(buckets):
        buckets[lob].extend(shared)
    return dict(buckets), notes


# ---------------- 2b. claims inside one LOB ----------------
def _identity(d: ExtractionDocument, lob: str) -> dict[str, Any]:
    out = {}
    for f in config.CLAIM_IDENTITY_FIELDS.get(lob, []):
        fv = d.extraction.fields.get(f)
        if fv is not None and fv.value not in (None, "") and fv.confidence >= config.MIN_CANDIDATE_CONFIDENCE:
            out[f] = comparable(f, normalize(f, fv.value))
    return out


def _same_claim(a: dict, b: dict) -> bool:
    """Same claim if no shared identity field disagrees and at least one agrees."""
    common = set(a) & set(b)
    return bool(common) and all(a[k] == b[k] for k in common)


@log_step(kind="helper")
def group_claims(lob: str, docs: list[ExtractionDocument]) -> tuple[list[tuple[dict, list[ExtractionDocument]]], list[str]]:
    """Split one LOB bucket into claims. Each distinct anchor identity is a claim; other documents join the
    claim they match, or all claims when they match none (shared evidence)."""
    groups: list[tuple[dict, list[ExtractionDocument]]] = []
    for d in docs:
        if d.classification.document_type not in config.CLAIM_ANCHORS:
            continue
        ident = _identity(d, lob)
        for gid, members in groups:
            if _same_claim(gid, ident) or not ident:
                gid.update({k: v for k, v in ident.items() if k not in gid})
                members.append(d)
                break
        else:
            groups.append((dict(ident), [d]))
    if len(groups) <= 1:
        return [(groups[0][0] if groups else {}, docs)], []
    notes = [f"{lob}: {len(groups)} claims in one email, split by "
             + "; ".join(", ".join(f"{k}={v}" for k, v in gid.items()) for gid, _ in groups)]
    for d in docs:
        if d.classification.document_type in config.CLAIM_ANCHORS:
            continue
        ident = _identity(d, lob)
        matches = [m for gid, m in groups if ident and _same_claim(gid, ident)]
        for m in (matches if len(matches) == 1 else [m for _, m in groups]):
            m.append(d)
        if len(matches) != 1:
            notes.append(f"{d.document_id}: matches {'several' if matches else 'no'} {lob} claim; shared by all")
    return groups, notes


# ---------------- 3. merge ----------------
def _rank(field: str, source: str) -> int:
    order = config.FIELD_PRIORITY_OVERRIDES.get(field, []) + config.DEFAULT_PRIORITY
    return order.index(source) if source in order else len(order)


_priority = _rank          # backwards-compatible name


def _score(field: str, cs: list[Candidate], class_conf: dict[str, float]) -> float:
    return sum((config.PRIORITY_DECAY ** _rank(field, c.source)) * c.confidence
               * class_conf.get(c.document_id or "", 1.0) for c in cs)


def merge_field(field: str, cands: list[Candidate],
                class_conf: dict[str, float] | None = None) -> tuple[GoldenField, Conflict | None]:
    class_conf = class_conf or {}
    groups: dict[object, list[Candidate]] = defaultdict(list)
    for c in cands:
        groups[comparable(field, c.value)].append(c)

    def best(cs: list[Candidate]) -> Candidate:
        return sorted(cs, key=lambda c: (_rank(field, c.source), -c.confidence))[0]

    if len(groups) == 1:
        top = best(cands)
        return GoldenField(value=top.value, confidence=max(c.confidence for c in cands),
                           chosen_by="agreement" if len(cands) > 1 else "single_source",
                           candidates=cands), None

    if config.RECONCILIATION_STRATEGY == "weighted_score":
        ranked = sorted(groups.values(), key=lambda cs: -_score(field, cs, class_conf))
        chosen_by = "weighted_score"
    else:
        ranked = sorted(groups.values(), key=lambda cs: (_rank(field, best(cs).source), -best(cs).confidence))
        chosen_by = "source_priority"
    winner, rivals = best(ranked[0]), [best(g) for g in ranked[1:]]
    strong_rivals = [] if field in config.FREE_TEXT_FIELDS else [
        r for r in rivals if r.confidence >= config.CONFLICT_MIN_CONFIDENCE and r.source != "EMAIL_BODY"]
    if strong_rivals:
        gf = GoldenField(value=winner.value, confidence=winner.confidence, status="conflict",
                         chosen_by="unresolved", candidates=cands)
        return gf, Conflict(field=field, candidates=[winner, *strong_rivals],
                            note=f"{winner.source} says {winner.value!r}, "
                                 + ", ".join(f"{r.source} says {r.value!r}" for r in strong_rivals))
    return GoldenField(value=winner.value, confidence=winner.confidence, chosen_by=chosen_by,
                       candidates=cands), None


@log_step(kind="helper")
def build_golden(case_id: str, lob: str, docs: list[ExtractionDocument],
                 tie_breaker: Reasoner | None = None, group: int = 1,
                 identity: dict[str, Any] | None = None) -> GoldenClaim:
    tie_breaker = tie_breaker or NoopReasoner()
    per_field: dict[str, list[Candidate]] = defaultdict(list)
    dropped = 0
    for d in docs:
        for name, fv in d.extraction.fields.items():
            if fv.confidence < config.MIN_CANDIDATE_CONFIDENCE:
                dropped += 1
                continue
            per_field[name].append(Candidate(
                value=normalize(name, fv.value), source=d.classification.document_type,
                document_id=d.document_id, confidence=fv.confidence, page=fv.page,
                evidence_uri=d.source.evidence_uri))
    class_conf = {d.document_id: d.classification.doc_type_confidence or 1.0 for d in docs}
    golden = GoldenClaim(case_id=case_id, lob=lob, document_ids=[d.document_id for d in docs], group=group,
                         identity={k: v for k, v in (identity or {}).items()})
    if dropped:
        golden.notes.append(f"{dropped} extracted values below {config.MIN_CANDIDATE_CONFIDENCE} ignored")
    for name, cands in sorted(per_field.items()):
        gf, conflict = merge_field(name, cands, class_conf)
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
    goldens: list[GoldenClaim] = []
    for lob, bdocs in sorted(buckets.items()):
        groups, gnotes = group_claims(lob, bdocs)
        notes += gnotes
        for i, (ident, gdocs) in enumerate(groups, start=1):
            goldens.append(build_golden(case_id, lob, gdocs, reasoner, group=i, identity=ident))
    keys = [g.claim_key for g in goldens]
    for g in goldens:
        g.siblings = [k for k in keys if k != g.claim_key]
        g.notes = notes + g.notes
        g.text_findings = reasoner.triage_text(g)
        for f in g.text_findings:
            notes.append(f"{g.claim_key}: text analysis found {f.flag} in {f.document_id} ({f.evidence!r})")
    return goldens, notes


# ---------------- orchestrator's integrity check of a reconciled JSON ----------------
def check_reconciled(g: GoldenClaim) -> list[str]:
    """Cheap structural checks the orchestrator runs before trusting a golden JSON (its own or one read
    from the reconciled_claims container). An empty list means it can go to validation."""
    issues = []
    if g.lob not in config.REQUIRED_FIELDS:
        issues.append(f"unknown LOB {g.lob!r}")
    if not g.fields:
        issues.append("no fields")
    if not g.document_ids:
        issues.append("no source documents listed (no evidence trail)")
    if g.version < 1:
        issues.append(f"bad version {g.version}")
    if not any(g.value(k) for k in ("policy_number", "insured_name")):
        issues.append("neither policy number nor insured name: cannot identify the policy")
    flagged = {n for n, f in g.fields.items() if f.status == "conflict"}
    listed = {c.field for c in g.conflicts}
    if flagged - listed:
        issues.append(f"fields marked as conflict but not listed: {sorted(flagged - listed)}")
    return issues
