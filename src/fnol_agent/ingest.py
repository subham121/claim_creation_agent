"""Integration app for sourcing input JSON (WBS 2.x).

The pilot reads from a folder; in Azure the same interface would be backed by Cosmos DB / ADLS
and triggered by a Service Bus `case.ready` event.
"""
import hashlib
import json
from pathlib import Path
from typing import Iterable, Protocol

from pydantic import ValidationError

from .models import ExtractionDocument
from .observability import log_step


class InputSource(Protocol):
    def load_case(self, case_ref: str) -> list[dict]: ...


class FolderSource:
    """Each case is a folder of extraction JSONs (one per attachment/segment)."""

    def __init__(self, root: str | Path):
        self.root = Path(root)

    def load_case(self, case_ref: str) -> list[dict]:
        folder = self.root / case_ref if not Path(case_ref).is_dir() else Path(case_ref)
        return [json.loads(p.read_text()) for p in sorted(folder.glob("*.json"))]


class InputRejected(Exception):
    pass


@log_step(kind="helper")
def validate_documents(raw_docs: Iterable[dict]) -> tuple[list[ExtractionDocument], list[str]]:
    """Schema check (WBS 2.2). Bad documents are rejected individually, not the whole case."""
    good, errors = [], []
    for raw in raw_docs:
        try:
            good.append(ExtractionDocument.model_validate(raw))
        except ValidationError as e:
            errors.append(f"{raw.get('document_id', '?')}: {e.errors()[0]['msg']}")
    return good, errors


@log_step(kind="helper")
def assemble_case(docs: list[ExtractionDocument]) -> tuple[str, list[ExtractionDocument], list[str]]:
    """Group into one case and drop exact duplicates (WBS 2.3)."""
    if not docs:
        raise InputRejected("no valid documents")
    case_ids = {d.case_id for d in docs}
    if len(case_ids) > 1:
        raise InputRejected(f"documents belong to several cases: {sorted(case_ids)}")
    seen, unique, notes = set(), [], []
    for d in docs:
        key = hashlib.sha256(
            json.dumps(d.extraction.model_dump(), sort_keys=True, default=str).encode()
            + d.classification.document_type.encode() + (d.source.page_range or "").encode()
        ).hexdigest()
        if key in seen:
            notes.append(f"dropped duplicate document {d.document_id}")
            continue
        seen.add(key)
        unique.append(d)
    return case_ids.pop(), unique, notes
