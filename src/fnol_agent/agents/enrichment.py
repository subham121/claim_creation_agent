"""Enrichment agent (WBS 6.x). Called by the orchestrator with the fields validation flagged.

* missing field              -> fill from the system of record (confidence 1.0, source=ENRICHMENT)
* low-confidence / email-only -> confirm against the system of record; if it agrees, confidence rises
                                 and the system becomes a corroborating source
* system disagrees with docs  -> raise a conflict; never overwrite what the documents say
"""
from __future__ import annotations

from .. import config
from ..integrations.clients import CustomerDataClient
from ..models import Candidate, Conflict, GoldenClaim, GoldenField
from ..normalize import comparable, normalize
from ..observability import log_step


@log_step(kind="tool")
def enrich(g: GoldenClaim, fields: list[str], customer: CustomerDataClient) -> tuple[GoldenClaim, bool, list[str]]:
    """Returns (new golden, changed?, notes)."""
    g = g.model_copy(deep=True)
    notes: list[str] = []
    changed = False
    targets = [f for f in fields if f in config.ENRICHABLE_FIELDS]
    for f in sorted(set(fields) - set(targets)):
        notes.append(f"{f}: no system of record can supply it")
    if not targets:
        return g, False, notes or ["nothing to enrich"]

    record = customer.lookup(g.value("policy_number")) or {}
    for field in targets:
        val = record.get(field)
        if val in (None, ""):
            notes.append(f"{field}: not in customer data server")
            continue
        cand = Candidate(value=normalize(field, val), source="ENRICHMENT", confidence=1.0,
                         evidence_uri=f"customer-data://policy/{g.value('policy_number')}")
        existing = g.fields.get(field)
        if existing is None or existing.value in (None, ""):
            g.fields[field] = GoldenField(value=cand.value, confidence=1.0, status="enriched",
                                          chosen_by="enrichment", candidates=[cand])
            notes.append(f"{field}: filled from customer data server")
            changed = True
        elif comparable(field, existing.value) == comparable(field, val):
            existing.candidates.append(cand)
            existing.confidence, existing.chosen_by = 1.0, "confirmed_by_system"
            notes.append(f"{field}: confirmed by customer data server (confidence -> 1.0)")
            changed = True
        elif field not in {c.field for c in g.conflicts}:
            g.conflicts.append(Conflict(field=field, candidates=[*existing.candidates, cand],
                                        note=f"documents say {existing.value!r}, system says {val!r}"))
            notes.append(f"{field}: system disagrees with documents -> conflict")
            changed = True
    if changed:
        g.version += 1
    return g, changed, notes
