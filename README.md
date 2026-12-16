# fnol_agent: LangGraph scaffold for the Bkly-FNOL agentic workflow

**Input:** one extraction/classification JSON per email attachment (or per segment of an attachment), produced by GenAI/ACU. All files share one schema: [`schemas/extraction_document.schema.json`](schemas/extraction_document.schema.json).
**Output:** for each email and line of business, either a claim created in Guidewire ClaimCenter (through the Kong middleware) or a draft in FNOL Express for a CSR, with the workflow paused until the CSR acts. Submissions are routed out.

**Pattern:** hub and spoke. The orchestration agent receives every request, and every agent reports back to it. Only the orchestrator decides what runs next:

| # | Orchestrator sees | Routes to |
|---|---|---|
| 1 | A collection of JSONs, not reconciled | Reconciliation agent → one golden JSON per LOB |
| 2 | A reconciled JSON (new, enriched or CSR-resubmitted) | Validation agent. **On PASS it calls the middleware itself** and gets a claim number |
| 3 | Validation failed and is retryable (missing minimum fields, low confidence), retries < 3 | Enrichment agent → back to 2 |
| 4 | Failed and not retryable (conflict, invalid policy, duplicate, injury triage), 3 retries used, or no progress | FNOL Express agent |
| 5 | A claim waiting on a CSR | `wait_for_csr` (LangGraph interrupt). The CSR's resubmit resumes at 2 |

![architecture](docs/architecture.png)

## Run it

```bash
pip install -e ".[dev]"            # or: pip install langgraph langgraph-checkpoint-sqlite pydantic httpx fastapi python-dateutil pytest
python -m fnol_agent demo          # all 6 sample emails + simulated CSR actions
python -m pytest -q                # 23 tests
python -m fnol_agent run samples/case_03_auto_conflict --db cp.db
python -m fnol_agent resume EM-1003-AUTO date_of_loss=2026-12-02 --db cp.db   # CSR resubmit, new process
python -m fnol_agent graph         # Mermaid of both compiled graphs
```

No network is needed. The dummy endpoints (`mock_services/app.py`) run in-process. To run them as a real server: `uvicorn fnol_agent.mock_services.app:app --port 8099`, then set `FNOL_API_BASE=http://localhost:8099`.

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
  config.py                 business rules to sign off: required fields, STP thresholds, source priority
  models.py                 input document, golden claim, verdicts
  ingest.py                 integration app: load, schema check, assemble, dedupe          (WBS 2)
  normalize.py              dates, phones, IDs, names
  agents/reconciliation.py  business process vote, LOB split, field merge, conflicts       (WBS 4)
  agents/validation.py      required fields, data quality, policy + duplicate checks      (WBS 5)
  agents/enrichment.py      fill-only enrichment from the customer data server             (WBS 6)
  agents/stp_gate.py        STP rules, used by the validation agent before calling the middleware (WBS 7.1)
  integrations/clients.py   policy, claims search, customer data, Kong/Guidewire (idempotent), FNOL Express
  integrations/guidewire_mapper.py  golden claim -> Guidewire payload                      (WBS 7.2)
  graphs/orchestration.py   LangGraph supervisor: orchestrator hub + 5 spokes (WBS 3)
  orchestrator.py           entry points: run_case, run_reconciled, csr_resubmit, csr_close
  mock_services/app.py      dummy endpoints (FastAPI)
  llm.py                    optional, bounded LLM tie-breaker (Azure OpenAI sketch); off by default
```

The orchestration graph, as compiled by LangGraph (every spoke returns to the hub):

![orchestration graph](docs/graph_orchestration.png)

The sequence diagram is in [`docs/sequence_orchestrator.png`](docs/sequence_orchestrator.png).

## Design decisions in this scaffold (override freely)

1. **Deterministic orchestration.** Routing reads only the state (reconciled?, verdict, retries). The pilot makes no LLM calls; the tie-breaker hook in `llm.py` may only *choose* among candidates.
2. **One checkpoint thread per email** (`thread_id = EM-1002`). Each LOB is a claim slot inside it that the orchestrator drives independently, so the Auto claim can be created while the GL claim waits on a CSR.
2a. **Retries:** at most 3 enrichment → validation cycles (`MAX_RETRIES`). Two early exits: verdicts enrichment can't fix go straight to FNOL Express, and a retry that changed nothing stops the loop (`STOP_ON_NO_PROGRESS`; set it to False to always use all 3).
3. **Conflicts:** two different values, each with confidence ≥ 0.90, from non-email sources. Free-text fields (location, description) never conflict; source priority decides them.
4. **STP:** every required field ≥ 0.95, less than 50% of required fields sourced only from the email body, no conflicts, no triage flags (injury, fatality, attorney).
5. **Enrichment is fill-only.** It fills missing fields and confirms low-confidence ones against the system of record. If a system value disagrees with a document, that becomes a conflict instead of an overwrite.
6. **Guidewire create is idempotent.** Idempotency-Key = claim key. On a 5xx/timeout, the claim writer looks the claim up before retrying (see the test `test_gateway_timeout_recovers_without_duplicate`).
7. **The CSR loop is a LangGraph `interrupt`.** The state is checkpointed (SQLite here, Cosmos DB in Azure), and FNOL Express resumes it with `Command(resume={"claim_key": ..., "action": "resubmit" | "close", "overrides": {...}})`.

## To productionise
- Swap `FolderSource` for a Cosmos DB / ADLS source, triggered by a Service Bus `case.ready` event.
- Swap the SQLite checkpointer for a Cosmos DB checkpointer, and point `FNOL_API_BASE` at Kong.
- Add OpenTelemetry tracing per node, Key Vault for secrets, and per-agent managed identities.
- Replace the mock contracts with the real Guidewire, FNOL Express and customer-data API specs.
