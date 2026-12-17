# fnol_agent: LangGraph scaffold for the Bkly-FNOL agentic workflow

**Input:** one extraction/classification JSON per email attachment (or per segment of an attachment), produced by GenAI/ACU. All files share one schema: [`schemas/extraction_document.schema.json`](schemas/extraction_document.schema.json).
**Output:** for each email and line of business, either a claim created in Guidewire ClaimCenter (through the Kong middleware) or a draft in FNOL Express for a CSR, with the workflow paused until the CSR acts. Submissions are routed out.

**Full design:** [docs/PIPELINE_DESIGN.md](docs/PIPELINE_DESIGN.md); development task breakdown: [docs/DEVELOPMENT_TASKS.md](docs/DEVELOPMENT_TASKS.md) (intake queue, state, reconciliation strategy, validation contracts, Kong interface, enrichment loop and circuit breakers, LLM / Azure AI Language suggestions).

**Intake:** `POST /requests` (transaction id + case id) is schema-checked and queued `READY` in the Cosmos `request_queue` container. Workers take requests FIFO with an ETag lease, run pre-checks (stale, duplicate case, already processed, no input, documents pending) and hand the case to the orchestrator. Request statuses: READY, IN_PROGRESS, WAITING, CLAIM_CREATED, PARTIALLY_CREATED, CLAIM_FAILED, REJECTED, DUPLICATE.

**Pattern:** hub and spoke. The orchestration agent receives every request, and every agent reports back to it. Only the orchestrator decides what runs next:

| # | Orchestrator sees | Routes to |
|---|---|---|
| 1 | Reconciled JSON already in the `reconciled_claims` container | skips reconciliation |
| 2 | A collection of extraction JSONs, not reconciled | Reconciliation agent → one golden JSON per claim (AUTO, GL, AUTO-2...) |
| 3 | A golden JSON that fails the integrity check | FNOL Express agent |
| 4 | A golden JSON (new, enriched or CSR-resubmitted) | Validation agent (checks + hints; it no longer creates the claim) |
| 5 | Validation passed | Claim creation agent → Kong → Guidewire claim number |
| 6 | Validation failed and the loop guard allows another attempt (max 5) | Enrichment agent, planned from validation hints → back to 4 |
| 7 | Failed and the loop guard stops (not retryable, no actionable hint, 5 attempts, no progress, same failure twice, time budget, system down), or claim creation failed | FNOL Express agent |
| 8 | A claim waiting on a CSR | `wait_for_csr` (LangGraph interrupt). The CSR's resubmit resumes at 4 |

![architecture](docs/architecture.png)

## Run it

Locally (offline: sample folders, in-process dummy services, no LLM):

```bash
uv venv --python 3.11 .venv
uv pip install --prerelease=if-necessary-or-explicit -e ".[dev]"    # or: pip install -U pip && pip install -e ".[dev]"
python -m fnol_agent demo          # all 6 sample emails + simulated CSR actions
python -m pytest -q                # 51 tests
python -m fnol_agent run samples/case_03_auto_conflict --db cp.db
python -m fnol_agent resume EM-1003-AUTO date_of_loss=2026-12-02 --db cp.db   # CSR resubmit, new process
uvicorn fnol_agent.api:app --port 8000                                          # the App Service API
```

In Azure (App Service + Cosmos DB + Azure OpenAI in Microsoft Foundry): see [`deploy/README.md`](deploy/README.md)
and [`.env.example`](.env.example). The modes are switched by environment settings:

| Setting | Azure | Local default | What it controls |
|---|---|---|---|
| `FNOL_INPUT_SOURCE` | `cosmos` | `folder` | where extraction JSONs are read from |
| `FNOL_CHECKPOINTER` | `cosmos` | `memory` (`sqlite` in the CLI with `--db`) | where paused workflows are kept |
| `FNOL_CONFIG_SOURCE` | `cosmos` | `defaults` | business rules: Cosmos document over the defaults in `config.py` |
| `FNOL_CLAIM_STORE` | `cosmos` | `memory` | where every version of the reconciled JSON is stored, with its status |
| `FNOL_AUDIT_SINK` | `cosmos` | `memory` | where audit events go (agent timing, tokens, API calls, retries) |
| `FNOL_LOG_FORMAT` | `json` | `json` | `json` lines for App Service / Log Analytics, or `text` for a terminal |
| `FNOL_LLM` | `azure` | `off` | Azure OpenAI reasoning through `langchain-azure-ai`, or rules only |
| `FNOL_INTEGRATIONS` | `placeholder` | `mock` | third-party APIs: not-yet-built placeholders, or the dummy services |

### API (App Service)

| Method | Path | Purpose |
|---|---|---|
| GET | `/health` | modes, rule source, model name, circuit breaker states |
| POST | `/requests` | submit a request (`transaction_id`, `case_id`, ...); 422 on a bad payload, 202 queued, 200 if the transaction id was already sent |
| GET | `/requests/{transaction_id}` | request status, reason code, result (claim numbers, drafts) |
| GET | `/requests?status=READY` | the queue, oldest first |
| POST | `/requests/process-next` | work the oldest READY request (timer trigger), or set `FNOL_WORKER=on` |
| POST | `/cases/{case_id}/run` | run one email's extraction JSONs from Cosmos DB |
| GET | `/cases/{case_id}` | current state of a case |
| POST | `/cases/reconciled` | run from an already reconciled golden claim |
| GET | `/cases/{case_id}/claims` | every stored version of the case's reconciled JSON |
| GET | `/claims/{claim_key}` | latest reconciled JSON of one claim, with status, verdict, claim number or draft |
| GET | `/cases/{case_id}/audit` | audit events of a case; filter with `?run_id=` and `?type=node&type=llm_call` |
| GET | `/cases/{case_id}/audit/runs` | one record per run with its summary (time per agent, tokens, API calls, retries) |
| POST | `/fnol-express/callback` | CSR `resubmit` (with `overrides`) or `close`; unknown or not-waiting claims get 409 |
| POST | `/admin/config/reload` | re-read the business rules from Cosmos DB |

### Logging and audit (`observability/`)

Two generic helper modules, usable by any LangGraph workflow:

Pipeline events (intake requests, routing decisions, the loop guard, circuit breakers) use `observe_event`, which
writes a log line and an audit event together. The full table is in [docs/PIPELINE_DESIGN.md §8a](docs/PIPELINE_DESIGN.md).

**`observability/logger.py`: how the graph ran.** Every line carries `run_id`, `transaction_id`, `case_id`, `node` and
`step`, so one run can be pulled out of the logs with a single filter. For each run it logs:

```
RUN START run_case
NODE START #5 validation_agent
STATE claims.AUTO.status: NEW -> VALIDATION_FAILED          # each state change, before -> after
STEP END helper missing_required ok in 0.1 ms               # tools / helpers (@log_step; helpers at DEBUG)
NODE END #5 validation_agent ok in 24.6 ms
ROUTE orchestrator -> enrichment_agent | MISSING_REQUIRED [insured_phone], retry 1/3
NODE END #9 wait_for_csr interrupted in 0.1 ms              # paused for a CSR
RUN END run_case ok in 44 ms: receive > orchestrator > reconciliation_agent > ...
OUTCOME WAITING_FOR_CSR: EM-1002-AUTO=CLAIM_CREATED, EM-1002-GL=AWAITING_CSR
```

**`observability/audit.py`: what each agent did and what it cost.** One event per unit of work, linked
by `run_id` and a parent/child tree, stored in the Cosmos DB container `audit_events` (partition key
`/case_id`):

| Event | What it records |
|---|---|
| `run` | entry point (run_case, csr_resubmit...), duration, outcome, and a summary: time per agent, tokens per model, calls / errors / latency / retries per API, the node path |
| `node` | one agent run: processing time, input (the claim it worked on), output (the state change), status |
| `tool` | one client call (`policy.get`, `guidewire.create_claim`...): arguments, result, error, latency |
| `api_call` | one HTTP request: method, URL, status code, latency, masked headers, request and response bodies, retry count |
| `llm_call` | one model call: model, latency, prompt and output, input / output / total tokens, retries |
| `retry` | a retry an operation made (attempt number and reason) |

Events are buffered per run and written in one batch when the run ends or pauses. A Cosmos DB outage is
logged and never stops a claim. Request and response bodies, prompts and state can hold personal data:
set `FNOL_AUDIT_CAPTURE_PAYLOADS=false` to keep only timings, tokens and statuses, and
`FNOL_AUDIT_TTL_DAYS` to expire old events. Secret-looking keys and headers are always masked.

### Reconciled JSON in Cosmos DB

Every version of each claim's reconciled (golden) JSON is stored in the `reconciled_claims` container
(partition key `/case_id`, id `{claim_key}-v{version}`): v1 from reconciliation, then one version per
enrichment that changed data and per CSR resubmission. Each record carries the stage, the current status,
verdict and reasons, and the claim number or FNOL Express draft. Writes are best effort: a store outage is
logged and never blocks a claim. See `claim_store.py`.

### Where the LLM is used (Azure OpenAI via Foundry)

Routing stays rule-based. The model, called through `langchain_azure_ai.chat_models.AzureAIOpenAIApiChatModel`
with structured outputs, does three bounded jobs (`llm.py`), each switchable in the Cosmos rules document:

1. **Conflict tie-break.** Picks one cited candidate or says unsure. For a minimum attribute it is only a
   recommendation shown on the CSR draft; the conflict stays open, so the LLM never alone sends a claim straight through.
2. **Free-text triage.** Reads loss descriptions, email text and injury notes for injury, fatality or attorney
   signals. It can only add a triage flag, and a finding is kept only if its quote really appears in the documents.
3. **CSR summary.** A short plain-language note on the FNOL Express draft.

Any model error falls back to the rules. Calls are traced to Application Insights with
`AzureAIOpenTelemetryTracer`, without message content unless `FNOL_TRACE_RECORD_CONTENT=true`.

### Third-party APIs: placeholders

Policy, claims search, customer data, Kong/Guidewire claim creation and FNOL Express are not ready yet.
`integrations/placeholders.py` documents each contract and raises `IntegrationPending`. The orchestrator
then sends the claim to FNOL Express with the reason, or, if FNOL Express is not ready either, marks the
case `PARKED`. Re-running a parked case later is safe: claim creation is idempotent.

## Sample emails (`samples/`)

| Case | Attachments | What it exercises | Outcome |
|---|---|---|---|
| `case_01_auto_stp` | ACORD 2, police report, vehicle image, email body | 3 date formats agree; free-text wording differs without a conflict | **Claim created** (straight-through) |
| `case_02_auto_gl_mixed` | One PDF segmented into ACORD 2 + ACORD 3, police report, vehicle image, dashcam (tagged GL), medical report, email body | Split into Auto + GL claims; dashcam moved to Auto; missing phone filled by enrichment | Auto: **claim created**. GL: **CSR, high priority** (injury triage flag) |
| `case_03_auto_conflict` | ACORD 2, police report, email body | ACORD and police report disagree on date of loss | **CSR**, then the CSR fixes it, resubmits, and the claim is **created** |
| `case_04_submission` | ACORD 125, ACORD 126, loss run, email body | Business-process vote | **Routed out** to underwriting |
| `case_05_duplicate` | ACORD 2, email body | Same policy and loss date as an existing claim | **CSR** (attach the documents to CLM-AU-000981) |
| `case_06_low_confidence` | Blurry ACORD 2 scan, email body | Phone 0.81 and VIN 0.88 fail STP; enrichment confirms both against the system of record | **Claim created** after 1 retry |

## How the code is laid out

```
src/fnol_agent/
  settings.py               environment settings and modes (Azure vs local)
  config.py                 business rules (defaults) + overrides from the Cosmos DB rules document
  azure_cosmos.py           Cosmos DB: extraction JSON source, rules document, reconciled claims, checkpointer
  claim_store.py            reconciled JSON versions + status (Cosmos, in-memory or off)
  observability/logger.py   structured run / node / state / route / helper logs with run context
  observability/audit.py    audit events (runs, agents, tools, HTTP, LLM tokens, retries) + run summary
  api.py                    FastAPI app for Azure App Service
  models.py                 input document, golden claim, verdicts
  ingest.py                 integration app: load, schema check, assemble, dedupe          (WBS 2)
  normalize.py              dates, phones, IDs, names
  agents/reconciliation.py  business process vote, LOB split, field merge, conflicts       (WBS 4)
  agents/validation.py      required fields, data quality, policy + duplicate checks      (WBS 5)
  agents/enrichment.py      fill-only enrichment from the customer data server             (WBS 6)
  agents/stp_gate.py        STP rules, used by the validation agent before calling the middleware (WBS 7.1)
  integrations/clients.py   interfaces + HTTP clients for the dummy services (policy, claims search,
                            customer data, Kong/Guidewire idempotent create, FNOL Express)
  integrations/placeholders.py  the real third-party APIs, to be implemented (raise IntegrationPending)
  integrations/guidewire_mapper.py  golden claim -> Guidewire payload                      (WBS 7.2)
  graphs/orchestration.py   LangGraph supervisor: orchestrator hub + 5 spokes (WBS 3)
  orchestrator.py           entry points: run_case, run_reconciled, csr_resubmit, csr_close
  mock_services/app.py      dummy endpoints (FastAPI) for local runs and tests
tools/seed_cosmos.py        create Cosmos containers, load the default rules and the sample emails
deploy/README.md            App Service + Cosmos DB + Foundry deployment steps
  llm.py                    Azure OpenAI reasoning via langchain-azure-ai (tie-break, text triage, CSR summary)
```

The orchestration graph, as compiled by LangGraph (every spoke returns to the hub):

![orchestration graph](docs/graph_orchestration.png)

The sequence diagram is in [`docs/sequence_orchestrator.png`](docs/sequence_orchestrator.png).

## Design decisions in this scaffold (override freely)

1. **Deterministic orchestration.** Routing reads only the state (reconciled?, verdict, retries). Azure OpenAI analyses text and explains, within the bounds above; it never decides the route.
2. **One checkpoint thread per email** (`thread_id = EM-1002`). Each LOB is a claim slot inside it that the orchestrator drives independently, so the Auto claim can be created while the GL claim waits on a CSR.
2a. **Retries:** at most 3 enrichment → validation cycles (`MAX_RETRIES`). Two early exits: verdicts enrichment can't fix go straight to FNOL Express, and a retry that changed nothing stops the loop (`STOP_ON_NO_PROGRESS`; set it to False to always use all 3).
3. **Conflicts:** two different values, each with confidence ≥ 0.90, from non-email sources. Free-text fields (location, description) never conflict; source priority decides them.
4. **STP:** every required field ≥ 0.95, less than 50% of required fields sourced only from the email body, no conflicts, no triage flags (injury, fatality, attorney).
5. **Enrichment is fill-only.** It fills missing fields and confirms low-confidence ones against the system of record. If a system value disagrees with a document, that becomes a conflict instead of an overwrite.
6. **Guidewire create is idempotent.** Idempotency-Key = claim key. On a 5xx/timeout, the claim writer looks the claim up before retrying (see the test `test_gateway_timeout_recovers_without_duplicate`).
7. **The CSR loop is a LangGraph `interrupt`.** The state is checkpointed (Cosmos DB in Azure via `langchain-azure-cosmosdb`, SQLite or memory locally), and FNOL Express resumes it with `Command(resume={"claim_key": ..., "action": "resubmit" | "close", "overrides": {...}})`.

## Still to do before go-live
- Implement the placeholders in `integrations/placeholders.py` once the Policy, Claims search, Customer data, Kong/Guidewire and FNOL Express specs arrive (workbook D04 to D11).
- Trigger `/cases/{case_id}/run` from the ACU "case ready" event (Service Bus or Event Grid) and post submissions to the underwriting queue.
- Turn on App Service Authentication, VNet integration and private endpoints; move any keys to Key Vault references.
- Tune STP thresholds and the LLM prompts on the labelled golden dataset before the shadow run.
