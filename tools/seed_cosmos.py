"""Create the Cosmos DB database and containers, then load the sample extraction JSONs and the
default business rules.

    python tools/seed_cosmos.py                    # uses COSMOSDB_ENDPOINT (+ COSMOSDB_KEY or az login)
    python tools/seed_cosmos.py --rules-only       # only (re)write the business-rules document

With Entra ID (no key), creating databases/containers needs a control-plane role; if that is not
available, create them with the Azure CLI commands in deploy/README.md and run with --skip-create.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from fnol_agent import config                        # noqa: E402
from fnol_agent.azure_cosmos import cosmos_client    # noqa: E402
from fnol_agent.settings import CosmosSettings       # noqa: E402


def default_rules_document(doc_id: str) -> dict:
    return {"id": doc_id, "version": 1, "description": "FNOL business rules (defaults from config.py)",
            "rules": config.snapshot()}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--rules-only", action="store_true")
    ap.add_argument("--skip-create", action="store_true")
    a = ap.parse_args()

    from azure.cosmos import PartitionKey
    s = CosmosSettings()
    client = cosmos_client(s)
    if a.skip_create:
        db = client.get_database_client(s.database)
        docs = db.get_container_client(s.documents_container)
        cfg = db.get_container_client(s.config_container)
    else:
        db = client.create_database_if_not_exists(s.database)
        docs = db.create_container_if_not_exists(s.documents_container, PartitionKey("/case_id"))
        cfg = db.create_container_if_not_exists(s.config_container, PartitionKey("/id"))
        db.create_container_if_not_exists(s.checkpoints_container, PartitionKey("/partition_key"))
        db.create_container_if_not_exists(s.claims_container, PartitionKey("/case_id"))
        db.create_container_if_not_exists(s.requests_container, PartitionKey("/transaction_id"))
        db.create_container_if_not_exists(s.audit_container, PartitionKey("/case_id"),
                                          default_ttl=-1)        # -1: items may carry their own ttl

    cfg.upsert_item(default_rules_document(s.config_document_id))
    print(f"wrote {s.config_container}/{s.config_document_id}")
    if a.rules_only:
        return
    n = 0
    for p in sorted((ROOT / "samples").glob("*/*.json")):
        d = json.loads(p.read_text())
        docs.upsert_item({"id": d["document_id"], **d})
        n += 1
    print(f"loaded {n} extraction documents into {s.documents_container}")


if __name__ == "__main__":
    main()
