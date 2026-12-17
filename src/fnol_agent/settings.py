"""Runtime settings, read from environment variables (Azure App Service "Application settings").

Business rules (thresholds, required fields, source priority...) are NOT here: they live in `config.py`
as defaults and are overridden from a Cosmos DB document at start-up (see `azure_cosmos.CosmosConfigStore`).

Modes let the same code run in Azure and on a laptop:

    FNOL_INPUT_SOURCE   cosmos | folder           where extraction JSONs are read from
    FNOL_CHECKPOINTER   cosmos | sqlite | memory  where paused workflows are persisted
    FNOL_CONFIG_SOURCE  cosmos | defaults         where business rules come from
    FNOL_CLAIM_STORE    cosmos | memory | off     where every reconciled (golden) JSON version is stored
    FNOL_LLM            azure  | off              Azure OpenAI via Microsoft Foundry (langchain-azure-ai),
                                                  or deterministic fallbacks only
    FNOL_INTEGRATIONS   placeholder | mock        third-party APIs: not-yet-built placeholders, or local dummies
    FNOL_AUDIT_SINK     cosmos | memory | off     where audit events (agent timing, tokens, API calls) are stored
    FNOL_REQUEST_QUEUE  cosmos | memory           where intake requests are queued (FIFO)
    FNOL_WORKER         on | off                  run the queue worker inside the web app
    FNOL_LOG_FORMAT     json | text               structured JSON lines (App Service) or readable text

Secrets: prefer managed identity (no keys). COSMOSDB_KEY / OPENAI_API_KEY are optional fallbacks and
should come from Key Vault references in App Service, never from source control.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(name: str, default: str = "") -> str:
    return os.getenv(name, default).strip()


@dataclass(frozen=True)
class CosmosSettings:
    endpoint: str = field(default_factory=lambda: _env("COSMOSDB_ENDPOINT"))
    key: str = field(default_factory=lambda: _env("COSMOSDB_KEY"))              # optional; else managed identity
    database: str = field(default_factory=lambda: _env("COSMOSDB_DATABASE", "fnol"))
    documents_container: str = field(default_factory=lambda: _env("COSMOSDB_DOCUMENTS_CONTAINER", "extraction_documents"))
    config_container: str = field(default_factory=lambda: _env("COSMOSDB_CONFIG_CONTAINER", "app_config"))
    config_document_id: str = field(default_factory=lambda: _env("COSMOSDB_CONFIG_DOCUMENT_ID", "fnol-business-rules"))
    checkpoints_container: str = field(default_factory=lambda: _env("COSMOSDB_CHECKPOINTS_CONTAINER", "checkpoints"))
    claims_container: str = field(default_factory=lambda: _env("COSMOSDB_CLAIMS_CONTAINER", "reconciled_claims"))
    audit_container: str = field(default_factory=lambda: _env("COSMOSDB_AUDIT_CONTAINER", "audit_events"))
    requests_container: str = field(default_factory=lambda: _env("COSMOSDB_REQUESTS_CONTAINER", "request_queue"))


@dataclass(frozen=True)
class AzureOpenAISettings:
    """Azure OpenAI models deployed in a Microsoft Foundry project, called with langchain-azure-ai
    (AzureAIOpenAIApiChatModel). Two connection patterns, as in the Microsoft Learn guide:

      1. Foundry project endpoint + Microsoft Entra ID (recommended; App Service managed identity
         needs the "Foundry User" role on the project):  FOUNDRY_PROJECT_ENDPOINT
      2. Direct OpenAI-compatible endpoint + API key:      OPENAI_BASE_URL + OPENAI_API_KEY
    """
    project_endpoint: str = field(default_factory=lambda: _env("AZURE_AI_PROJECT_ENDPOINT")
                                  or _env("FOUNDRY_PROJECT_ENDPOINT"))
    endpoint: str = field(default_factory=lambda: _env("OPENAI_BASE_URL"))
    api_key: str = field(default_factory=lambda: _env("OPENAI_API_KEY"))
    reasoning_model: str = field(default_factory=lambda: _env("FNOL_REASONING_MODEL"))   # deployment name
    use_responses_api: bool = field(default_factory=lambda: _env("FNOL_LLM_USE_RESPONSES_API", "true").lower() == "true")
    reasoning_effort: str = field(default_factory=lambda: _env("FNOL_LLM_REASONING_EFFORT"))  # e.g. low; reasoning models only
    max_retries: int = field(default_factory=lambda: int(_env("FNOL_LLM_MAX_RETRIES", "2")))
    # Tracing to Application Insights / Foundry observability (langchain-azure-ai OpenTelemetry tracer)
    appinsights_connection_string: str = field(default_factory=lambda: _env("APPLICATIONINSIGHTS_CONNECTION_STRING"))
    record_content: bool = field(default_factory=lambda: _env("FNOL_TRACE_RECORD_CONTENT", "false").lower() == "true")


@dataclass(frozen=True)
class Settings:
    input_source: str = field(default_factory=lambda: _env("FNOL_INPUT_SOURCE", "folder"))
    checkpointer: str = field(default_factory=lambda: _env("FNOL_CHECKPOINTER", "memory"))
    config_source: str = field(default_factory=lambda: _env("FNOL_CONFIG_SOURCE", "defaults"))
    claim_store: str = field(default_factory=lambda: _env("FNOL_CLAIM_STORE", "memory"))
    llm: str = field(default_factory=lambda: _env("FNOL_LLM", "off"))
    integrations: str = field(default_factory=lambda: _env("FNOL_INTEGRATIONS", "mock"))
    samples_dir: str = field(default_factory=lambda: _env("FNOL_SAMPLES_DIR", "samples"))
    sqlite_path: str = field(default_factory=lambda: _env("FNOL_SQLITE_PATH", ".fnol_checkpoints.db"))
    request_queue: str = field(default_factory=lambda: _env("FNOL_REQUEST_QUEUE", "memory"))
    worker: str = field(default_factory=lambda: _env("FNOL_WORKER", "off"))                  # on | off
    worker_poll_seconds: float = field(default_factory=lambda: float(_env("FNOL_WORKER_POLL_SECONDS", "5")))
    audit_sink: str = field(default_factory=lambda: _env("FNOL_AUDIT_SINK", "memory"))
    audit_capture_payloads: bool = field(default_factory=lambda: _env("FNOL_AUDIT_CAPTURE_PAYLOADS", "true").lower() == "true")
    audit_max_payload_chars: int = field(default_factory=lambda: int(_env("FNOL_AUDIT_MAX_PAYLOAD_CHARS", "20000")))
    audit_ttl_days: int = field(default_factory=lambda: int(_env("FNOL_AUDIT_TTL_DAYS", "0")))       # 0 = keep
    log_format: str = field(default_factory=lambda: _env("FNOL_LOG_FORMAT", "json"))
    log_level: str = field(default_factory=lambda: _env("FNOL_LOG_LEVEL", "INFO"))
    cosmos: CosmosSettings = field(default_factory=CosmosSettings)
    openai: AzureOpenAISettings = field(default_factory=AzureOpenAISettings)

    def check(self) -> list[str]:
        """Return configuration problems (empty = ready). Called at start-up so a bad deploy fails fast."""
        problems = []
        allowed = {"input_source": {"cosmos", "folder"}, "checkpointer": {"cosmos", "sqlite", "memory"},
                   "config_source": {"cosmos", "defaults"}, "claim_store": {"cosmos", "memory", "off"},
                   "llm": {"azure", "off"}, "audit_sink": {"cosmos", "memory", "off"},
                   "log_format": {"json", "text"}, "integrations": {"placeholder", "mock"},
                   "request_queue": {"cosmos", "memory"}, "worker": {"on", "off"}}
        for name, values in allowed.items():
            if getattr(self, name) not in values:
                problems.append(f"FNOL_{name.upper()}={getattr(self, name)!r}; expected one of {sorted(values)}")
        uses_cosmos = "cosmos" in (self.input_source, self.checkpointer, self.config_source, self.claim_store,
                                   self.audit_sink, self.request_queue)
        if uses_cosmos and not self.cosmos.endpoint:
            problems.append("COSMOSDB_ENDPOINT is required when any FNOL_* setting is 'cosmos'")
        if self.llm == "azure":
            o = self.openai
            if not (o.project_endpoint or (o.endpoint and o.api_key)):
                problems.append("FNOL_LLM=azure needs FOUNDRY_PROJECT_ENDPOINT (Entra ID) "
                                "or OPENAI_BASE_URL + OPENAI_API_KEY")
            if not o.reasoning_model:
                problems.append("FNOL_REASONING_MODEL (the model deployment name) is required when FNOL_LLM=azure")
        return problems


def azure_profile() -> dict[str, str]:
    """The App Service settings for a full Azure deployment (documented in deploy/README.md)."""
    return {"FNOL_INPUT_SOURCE": "cosmos", "FNOL_CHECKPOINTER": "cosmos", "FNOL_CONFIG_SOURCE": "cosmos",
            "FNOL_CLAIM_STORE": "cosmos", "FNOL_AUDIT_SINK": "cosmos", "FNOL_LOG_FORMAT": "json",
            "FNOL_REQUEST_QUEUE": "cosmos", "FNOL_WORKER": "on",
            "FNOL_LLM": "azure", "FNOL_INTEGRATIONS": "placeholder"}
