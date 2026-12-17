"""Azure Cosmos DB (NoSQL API) adapters: extraction JSONs, business-rule configuration and the
LangGraph checkpointer. Authentication uses managed identity (DefaultAzureCredential) unless a key is set.

Containers (database `fnol` by default):

    extraction_documents  partition key /case_id   one item per GenAI/ACU extraction JSON (id = document_id)
    app_config            partition key /id        one item {"id": "fnol-business-rules", "rules": {...}}
    reconciled_claims     partition key /case_id   one item per golden-claim version (see claim_store.py)
    request_queue         partition key /transaction_id  intake requests and their status (intake/)
    audit_events          partition key /case_id   one item per run / node / tool / API / LLM event
                                                   (see observability/audit.py); optional default TTL
    checkpoints           (managed by langchain-azure-cosmosdb's CosmosDBSaverSync)

`tools/seed_cosmos.py` creates the containers and loads the samples and the default rules.
"""
from __future__ import annotations

import logging
from typing import Any, Optional

from . import config
from .settings import CosmosSettings

log = logging.getLogger(__name__)

COSMOS_SYSTEM_FIELDS = {"id", "_rid", "_self", "_etag", "_attachments", "_ts", "_lsn"}


def cosmos_client(s: CosmosSettings):
    from azure.cosmos import CosmosClient
    if s.key:
        return CosmosClient(s.endpoint, credential=s.key)
    from azure.identity import DefaultAzureCredential
    return CosmosClient(s.endpoint, credential=DefaultAzureCredential())


def _strip(item: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in item.items() if k not in COSMOS_SYSTEM_FIELDS}


class CosmosInputSource:
    """InputSource backed by Cosmos DB: all extraction JSONs of one email (case_id)."""

    def __init__(self, container):
        self.container = container

    @classmethod
    def from_settings(cls, s: CosmosSettings, client=None) -> "CosmosInputSource":
        client = client or cosmos_client(s)
        return cls(client.get_database_client(s.database).get_container_client(s.documents_container))

    def load_case(self, case_ref: str) -> list[dict]:
        items = self.container.query_items(
            query="SELECT * FROM c WHERE c.case_id = @case_id",
            parameters=[{"name": "@case_id", "value": case_ref}],
            partition_key=case_ref)
        docs = sorted((_strip(i) for i in items), key=lambda d: d.get("document_id", ""))
        if not docs:
            raise LookupError(f"no extraction documents found in Cosmos DB for case {case_ref}")
        return docs


class CosmosConfigStore:
    """Reads the business-rule document and applies it on top of the defaults in config.py."""

    def __init__(self, container, document_id: str):
        self.container = container
        self.document_id = document_id

    @classmethod
    def from_settings(cls, s: CosmosSettings, client=None) -> "CosmosConfigStore":
        client = client or cosmos_client(s)
        container = client.get_database_client(s.database).get_container_client(s.config_container)
        return cls(container, s.config_document_id)

    def read(self) -> Optional[dict[str, Any]]:
        from azure.cosmos.exceptions import CosmosResourceNotFoundError
        try:
            return self.container.read_item(item=self.document_id, partition_key=self.document_id)
        except CosmosResourceNotFoundError:
            return None

    def load(self) -> list[str]:
        """Apply the document. A missing document keeps the defaults (logged); a malformed one raises."""
        doc = self.read()
        if doc is None:
            log.warning("config document %s not found; using defaults from config.py", self.document_id)
            return config.apply_overrides({}, source="defaults (cosmos document missing)")
        version = doc.get("version", "?")
        changed = config.apply_overrides(doc.get("rules", {}), source=f"cosmos:{self.document_id}@v{version}")
        log.info("business rules loaded from Cosmos DB (v%s), overridden: %s", version, changed)
        return changed


class CosmosClaimStore:
    """Reconciled (golden) claim versions with their workflow status, queryable by case and claim."""

    def __init__(self, container):
        self.container = container

    @classmethod
    def from_settings(cls, s: CosmosSettings, client=None) -> "CosmosClaimStore":
        client = client or cosmos_client(s)
        return cls(client.get_database_client(s.database).get_container_client(s.claims_container))

    def save(self, record: dict[str, Any]) -> None:
        self.container.upsert_item(record)

    def latest(self, claim_key: str) -> Optional[dict[str, Any]]:
        from .models import split_claim_key
        case_id = split_claim_key(claim_key)[0]
        items = list(self.container.query_items(
            query="SELECT TOP 1 * FROM c WHERE c.claim_key = @k ORDER BY c.version DESC",
            parameters=[{"name": "@k", "value": claim_key}], partition_key=case_id))
        return _strip_system(items[0]) if items else None

    def for_case(self, case_id: str) -> list[dict[str, Any]]:
        items = self.container.query_items(              # sorted here: no composite index needed
            query="SELECT * FROM c WHERE c.case_id = @c",
            parameters=[{"name": "@c", "value": case_id}], partition_key=case_id)
        return sorted((_strip_system(i) for i in items), key=lambda r: (r["claim_key"], r["version"]))


class CosmosAuditSink:
    """Audit events (observability/audit.py) in their own container, queryable by case and run."""

    def __init__(self, container):
        self.container = container

    @classmethod
    def from_settings(cls, s: CosmosSettings, client=None) -> "CosmosAuditSink":
        client = client or cosmos_client(s)
        return cls(client.get_database_client(s.database).get_container_client(s.audit_container))

    def write(self, events: list[dict[str, Any]]) -> None:
        failed = 0
        for e in events:
            try:
                self.container.upsert_item(e)
            except Exception as ex:                       # keep writing the rest of the batch
                failed += 1
                last = ex
        if failed:
            raise RuntimeError(f"{failed}/{len(events)} audit events not written: {last}")

    def query(self, case_id: str, run_id: Optional[str] = None,
              types: Optional[list[str]] = None) -> list[dict[str, Any]]:
        q, params = "SELECT * FROM c WHERE c.case_id = @c", [{"name": "@c", "value": case_id}]
        if run_id:
            q += " AND c.run_id = @r"
            params.append({"name": "@r", "value": run_id})
        if types:
            q += " AND ARRAY_CONTAINS(@t, c.type)"
            params.append({"name": "@t", "value": list(types)})
        items = self.container.query_items(query=q, parameters=params, partition_key=case_id)
        return sorted((_strip_system(i) for i in items),
                      key=lambda e: (e.get("started_at") or "", e.get("seq") or 0))


class CosmosRequestQueue:
    """Intake request queue (intake/queue.py) on Cosmos DB. FIFO pick-up is a cross-partition query on
    status + available_at ordered by enqueued_at, then an ETag-conditional replace, so two workers can never
    lease the same request (the loser gets 412 and tries the next one)."""

    def __init__(self, container):
        self.container = container

    @classmethod
    def from_settings(cls, s: CosmosSettings, client=None) -> "CosmosRequestQueue":
        client = client or cosmos_client(s)
        return cls(client.get_database_client(s.database).get_container_client(s.requests_container))

    @staticmethod
    def _rec(item):
        from .intake.models import RequestRecord
        rec = RequestRecord.model_validate(_strip_system(item))
        rec.etag = item.get("_etag")
        return rec

    def add(self, rec):
        from azure.cosmos.exceptions import CosmosResourceExistsError
        try:
            item = self.container.create_item(rec.model_dump(mode="json"))
        except CosmosResourceExistsError:
            raise KeyError(rec.transaction_id)
        return self._rec(item)

    def get(self, transaction_id):
        from azure.cosmos.exceptions import CosmosResourceNotFoundError
        try:
            return self._rec(self.container.read_item(transaction_id, partition_key=transaction_id))
        except CosmosResourceNotFoundError:
            return None

    def save(self, rec):
        return self._rec(self.container.upsert_item(rec.model_dump(mode="json")))

    def _query(self, q, params, cross=True):
        return list(self.container.query_items(query=q, parameters=params, enable_cross_partition_query=cross))

    def claim_next(self, worker_id):
        from azure.core import MatchConditions
        from azure.cosmos.exceptions import CosmosAccessConditionFailedError
        from .intake.models import utcnow
        from .intake.queue import lease
        rows = self._query("SELECT TOP 20 * FROM c WHERE c.status = 'READY' AND c.available_at <= @now "
                           "ORDER BY c.enqueued_at", [{"name": "@now", "value": utcnow().isoformat()}])
        for item in rows:
            rec = lease(self._rec(item), worker_id)
            try:
                return self._rec(self.container.replace_item(item["id"], rec.model_dump(mode="json"),
                                                             etag=item["_etag"],
                                                             match_condition=MatchConditions.IfNotModified))
            except CosmosAccessConditionFailedError:       # another worker took it
                continue
        return None

    def by_case(self, case_id):
        rows = self._query("SELECT * FROM c WHERE c.case_id = @c", [{"name": "@c", "value": case_id}])
        return sorted((self._rec(i) for i in rows), key=lambda r: r.enqueued_at)

    def list(self, status=None, limit=100):
        q, p = "SELECT * FROM c", []
        if status is not None:
            q += " WHERE c.status = @s"
            p.append({"name": "@s", "value": getattr(status, "value", status)})
        return [self._rec(i) for i in self._query(q + " ORDER BY c.enqueued_at", p)][:limit]

    def requeue_expired(self):
        from .intake.models import RequestStatus, utcnow
        rows = self._query("SELECT * FROM c WHERE c.status = 'IN_PROGRESS' AND c.lease_until < @now",
                           [{"name": "@now", "value": utcnow().isoformat()}])
        for item in rows:
            self.save(self._rec(item).move(RequestStatus.READY, "lease expired; worker did not finish"))
        return len(rows)


def _strip_system(item: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in item.items() if not k.startswith("_")}


def cosmos_checkpointer(s: CosmosSettings):
    """LangGraph checkpointer on Cosmos DB (langchain-azure-cosmosdb)."""
    from langchain_azure_cosmosdb import CosmosDBSaverSync
    return CosmosDBSaverSync(database_name=s.database, container_name=s.checkpoints_container,
                             endpoint=s.endpoint, key=s.key or None)
