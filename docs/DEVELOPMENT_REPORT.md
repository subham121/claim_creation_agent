# FNOL agentic workflow: development report

Date: 16 Dec 2026 · Code base: `Berkley_FNOL/agentic` (from `fnol_agent_scaffold.zip`)

## 1. Summary

The scaffold is a working, deterministic LangGraph implementation of the hub-and-spoke design in `architecture.png` and `sequence_orchestrator.png`. Every agent in the diagrams exists, every routing rule (1 to 5) is coded, and all 17 steps of the sequence diagram run end to end against in-process dummy endpoints. The workspace installs cleanly, all 23 tests pass, the six sample emails produce the expected outcomes, and the CSR pause/resume works across processes with a SQLite checkpoint.

What is missing is everything around the core: the real intake trigger, real system integrations, the FNOL Express callback API, failure handling for downstream outages, document attachment and acknowledgements, observability, security and Azure deployment. Of the 40 build tickets in `FNOL_technical_sequence_flow.xlsx`, about 24 are built against mocks, 11 are partly built and 5 are not started. None of the 23 design and infrastructure tickets (AD01 to AD12, IN01 to IN12) are code work, but the scaffold already gives drafts for several of them.

## 2. Workspace setup

| Item | Result |
|---|---|
| Source used | `fnol_agent_scaffold.zip` (the later build, 21:16). `fnol_agent_scaffold_1.zip` is the earlier two-graph version (Intake graph + Claim graph) that matches `architecture_1.png`; it is superseded. |
| Location | `/Users/subhasishmishra/Berkley_FNOL/agentic` |
| Python | 3.11.16 virtual env at `.venv` (created with `uv`) |
| Install | `uv pip install -e ".[dev]"` → langgraph 1.3.3, langgraph-checkpoint-sqlite 3.2.0, pydantic 2.14, fastapi 0.168, httpx 0.29 |
| Fix applied | Tests import `jsonschema`, which no dependency declared, so collection failed. Added `jsonschema` and `uvicorn` to the `dev` extra in `pyproject.toml`. |
| Version control | Local git repo initialised with a `.gitignore` and one initial commit. No remote. |
| Tests | `python -m pytest -q` → **23 passed** in 1.5 s |
| Demo | `python -m fnol_agent demo` → all six cases give the outcomes in the README table |
| Checkpoint resume | `run case_03 --db cp.db`, then `resume EM-1003-AUTO date_of_loss=2026-12-02 --db cp.db` in a new process → claim created |
| Mock endpoints over HTTP | `uvicorn fnol_agent.mock_services.app:app --port 8099` and `FNOL_API_BASE=http://localhost:8099` with the `Orchestrator` class: cases 01, 05 and 06 ran over real HTTP (13 requests) with correct outcomes |

Commands:

```bash
cd /Users/subhasishmishra/Berkley_FNOL/agentic
source .venv/bin/activate
python -m pytest -q
python -m fnol_agent demo
python -m fnol_agent run samples/case_03_auto_conflict --db cp.db
python -m fnol_agent resume EM-1003-AUTO date_of_loss=2026-12-02 --db cp.db
```

## 3. Mapping to the architecture diagram (`architecture.png`)

| Diagram box | Code | State |
|---|---|---|
| Request (JSONs or reconciled JSON) | `Orchestrator.run_case`, `Orchestrator.run_reconciled` | Built (Python entry points only, no service endpoint or queue listener) |
| receive: schema check, dedupe, claim vs submission vote | `graphs/orchestration.py::receive`, `ingest.py`, `reconciliation.decide_business_process` | Built, with gaps (see S03, S04, S06) |
| Orchestration agent: routes on state, every agent reports back, max 3 retries | `orchestrator` node; every spoke has an edge back to it; `config.MAX_RETRIES = 3`, `STOP_ON_NO_PROGRESS` | Built |
| 1 Reconciliation agent: N JSONs → 1 golden JSON per LOB | `agents/reconciliation.py` (vote, LOB bucketing, priority merge, conflicts, optional tie-breaker) | Built |
| 2 Validation agent: rules + STP, on PASS calls middleware | `agents/validation.py` + `agents/stp_gate.py` + `integrations/guidewire_mapper.py` | Built against mocks; mapping codes are placeholders |
| 3 Enrichment agent: fill missing, confirm low-confidence | `agents/enrichment.py` | Built (customer data server only, static field list) |
| 4 FNOL Express agent: draft + reasons + evidence, priority by triage | `fnol_express_agent` node | Built (no LLM summary) |
| 5 wait_for_csr: interrupt, checkpoint, resume on CSR action | `wait_for_csr` node with LangGraph `interrupt`; `csr_resubmit`, `csr_close` | Built (no callback API) |
| Underwriting queue | `route_out` node | Partial: logs a status only, sends nothing |
| Policy API + claims search | `PolicyClient`, `ClaimsSearchClient`, mock endpoints | Mock only |
| Middleware (Kong) → Guidewire ClaimCenter | `GuidewireClient` (Idempotency-Key, lookup by external ref on 5xx) | Mock only, no auth |
| Customer data server | `CustomerDataClient` | Mock only |
| FNOL Express (CSR inbox) + resubmit/close | `FnolExpressClient.create_draft`; resume via Python/CLI | Draft API mocked; callback not built |
| Checkpointer (from `architecture_1.png`: SQLite now, Cosmos later) | `SqliteSaver` / `InMemorySaver` | SQLite built; Cosmos not built |

Differences from the older design in `architecture_1.png`, which the current code has replaced on purpose: one orchestration graph instead of separate intake and claim graphs, 3 retries instead of 2, duplicates go to a CSR instead of a "link duplicate" node, and STP plus claim writing sit inside the Validation agent.

## 4. Mapping to the sequence diagram (`sequence_orchestrator.png`)

| Steps | Behaviour | Where | State |
|---|---|---|---|
| 1 | Request: collection of JSONs for one email | `run_case` | Built |
| 2 | reconciled? no | `orchestrator` checks `reconciled` | Built |
| 3–4 | reconcile → one golden JSON per LOB | `reconciliation_agent` | Built |
| 5 | validate(golden vN) | `validation_agent` | Built |
| 6–8 | rules + STP pass → create claim with Idempotency-Key = case-LOB → claim number → CLAIM_CREATED | `validation.run`, `GuidewireClient.create_claim` | Built (mock) |
| 9 | failed → status + fields to fix | slot `VALIDATION_FAILED` with verdict, fields, reasons | Built |
| 10 | retryable and retries < 3? | `orchestrator` | Built, plus early stop on no progress |
| 11–12 | enrich(fields) → golden vN+1 | `enrichment_agent` | Built |
| 13 | notify FNOL Express (golden, reasons, evidence) | `fnol_express_agent` | Built (mock) |
| 14 | draft in CSR inbox | mock `/fnolexpress/v1/drafts` | Mock only |
| 15 | interrupt, state checkpointed | `wait_for_csr` | Built |
| 16 | CSR resubmits with fixes (resume) | `csr_resubmit` (Python/CLI) | Partial: no API for FNOL Express to call |
| 17 | validate(golden, CSR overrides) | slot `RESUBMITTED` → validation | Built |

## 5. Ticket-by-ticket status (Sequence flow sheet, S01–S40)

Built = works end to end against the mocks and is covered by the demo or tests. Partial = the logic exists but something the ticket asks for is missing. Not built = no code.

| Ticket | What it asks for | State | Gap |
|---|---|---|---|
| S01 | Listen for the "case ready" Service Bus event | Not built | No listener; only CLI/Python entry points |
| S02 | Load all JSONs of an email from Cosmos DB / ADLS | Partial | `FolderSource` reads a local folder only |
| S03 | Schema check; bad files to dead-letter | Partial | Bad files are rejected one by one and noted in history, but nothing goes to a dead-letter queue. If every file is bad, `InputRejected` is raised and the run crashes instead of going to a CSR |
| S04 | Dedupe files and emails; one case per email | Partial | Exact duplicate files within a case are dropped. Forwarded or CC'd copies of the same email (UC13) are not detected |
| S05 | Create case and checkpoint thread (thread_id = case_id) | Built | SQLite only |
| S06 | Claim vs submission weighted vote | Built | `UNKNOWN` is routed to underwriting like a submission; it should go to a CSR. A mixed claim + submission email is treated as one or the other |
| S07 | Route submissions to the underwriting queue | Partial | No underwriting client; status is set and logged only |
| S08 | Skip reconciliation for reconciled input | Built | `run_reconciled`, tested |
| S09 | Normalise dates, phones, IDs, names | Built | Date and phone rules follow assumption A16 (+91 default) and need confirming |
| S10 | Split by LOB, fix mislabelled documents | Built | Tested with the dashcam case |
| S11 | Merge with the source-priority matrix | Built | Matrix in `config.py` is an assumption until claims ops signs off |
| S12 | Flag conflicts; optional LLM tie-breaker | Built / Partial | Rule-based conflicts built and tested. `AzureOpenAITieBreaker` is a sketch, not tested and off by default |
| S13 | Return golden JSON per LOB as claim slots | Built | |
| S14 | Send each slot to validation | Built | |
| S15 | Policy check | Built (mock) | |
| S16 | Duplicate claim search | Built (mock) | Rule is policy + loss date (A12) |
| S17 | Conflicts, minimum fields, data quality | Built | |
| S18 | STP rules | Built | Thresholds are assumptions (A05) |
| S19 | Map to Guidewire FNOL payload | Partial | Field names and typelist codes are placeholders until the Guidewire contract (D08) |
| S20 | Create claim via Kong with Idempotency-Key | Built (mock) | No Kong auth, TLS or rate-limit handling |
| S21 | On 5xx/timeout, look up before retry | Built (mock) | Retries happen immediately; the ticket asks for backoff |
| S22 | Store claim number, write outbox/audit record | Partial | Claim number stored in state; no outbox or audit record |
| S23 | Report verdict, reasons, fields on failure | Built | |
| S24 | Retryable and retries < 3 decision | Built | |
| S25 | Plan which system can supply each field | Partial | Static `ENRICHABLE_FIELDS` list; no planner |
| S26 | Fetch from customer data server and policy system | Partial | Customer data server only; policy system not used for enrichment |
| S27 | Fill and confirm without overwriting | Built | Tested |
| S28 | Return enriched JSON; stop if nothing changed | Built | Tested |
| S29 | Route non-retryable / exhausted / stalled to FNOL Express | Built | Tested |
| S30 | Create CSR draft with reasons, evidence, priority | Built (mock) | No LLM summary for the CSR |
| S31 | Pause and persist until the CSR acts | Built | |
| S32 | Receive FNOL Express callback; reject unknown claim_key | Partial | No HTTP callback endpoint. An unknown claim_key raises `KeyError` instead of being rejected |
| S33 | Apply CSR overrides as top priority, re-validate | Built | Tested |
| S34 | Close slot when CSR closes it | Built | Reason is only in history, not in an audit log |
| S35 | Attach email documents to the claim in Guidewire | Not built | Needs D10 |
| S36 | Send the reporter an acknowledgement | Not built | Needs D12 |
| S37 | Finish case and record KPIs | Partial | Case status set; no KPI events |
| S38 | Default any agent/API failure to the CSR path | Not built | A 503 from the Policy API crashes the run (verified). Only Guidewire errors are handled |
| S39 | Trace every decision with PII masked | Not built | History list only; no OpenTelemetry, no decision log |
| S40 | Replay a case from stored JSONs | Partial | Re-running a case works and returns the same claim number thanks to idempotency (verified), but there is no replay tool over ADLS |

Use-case coverage from the Use cases sheet: UC01, 02, 03, 04, 05, 06, 07, 08, 09, 10, 11, 14, 16, 17, 19 and 20 are exercised by the samples or tests. UC12 is partly covered (rejection works, no dead-letter). UC13, UC15 (through the CSR path with a real error) and UC18 are not covered.

## 6. Design and infrastructure tickets (AD, IN)

These are not code, but the scaffold gives drafts for some:

| Ticket | Draft available in the scaffold |
|---|---|
| AD02 input contract and golden schema | `schemas/extraction_document.schema.json`, `models.py` |
| AD03 business rules | `config.py` (required fields, STP thresholds, source priority, triage flags), all marked as assumptions |
| AD04 orchestrator design | `graphs/orchestration.py`, README routing table, diagrams |
| AD05 agent contracts | Verdict enum and claim-slot statuses in `models.py` and the graph |
| AD06 interface control | Mock endpoint shapes in `mock_services/app.py` and `config.Endpoints` |
| AD07 LLM use | `llm.py` tie-breaker hook only |
| AD11 test strategy | 23 unit/integration tests and 6 synthetic sample emails (not a labelled real dataset) |

Nothing exists yet for AD01, AD08, AD09, AD10, AD12 or any IN ticket (Azure environments, CI/CD, Container Apps, Service Bus, Cosmos DB, Key Vault and identities, networking to on-prem Kong, AI Foundry, observability, security hardening).

## 7. Other findings in the code

1. The CLI always uses the in-process mocks. `FNOL_API_BASE` is read by `config.py` but `default_orchestrator()` ignores it, so the README's "run them as a real server" instruction only works through the `Orchestrator` class, not the CLI.
2. The README says `python -m fnol_agent graph` prints "both compiled graphs"; there is only one now.
3. The JSON Schema file and the Pydantic model are two separate definitions of the input contract. A test keeps the samples valid against the schema, but nothing keeps the two definitions in step.
4. Mock services keep state in module-level globals, so claim numbers restart per process. That is fine for tests but means the mock server is not a stable shared test stub.
5. All Guidewire, FNOL Express and customer-data contracts are guesses until the real specs arrive (D04 to D11).
6. `Berkley_FNOL` also holds `Claude-Duet-1.261214.dmg` (224 MB), which is unrelated to the project.

## 8. Recommended next steps

In priority order for the pilot:

1. **Close the design blockers** that change the code most: Guidewire FNOL contract and idempotency support (D08, D09), FNOL Express draft and callback API (D11), and claims ops sign-off of the rules in `config.py` (D17).
2. **Failure handling (S38) and callback safety (S32):** catch downstream errors in each agent and route to FNOL Express or park for retry; reject unknown or not-waiting claim keys.
3. **Service shell:** a FastAPI app with the FNOL Express callback endpoint and a Service Bus listener for "case ready" (S01, S32), with an `InputSource` backed by Cosmos DB / ADLS (S02).
4. **Intake hardening:** dead-letter for bad files, a CSR fallback when no file is valid, email-level dedupe by Message-ID and content hash (S03, S04), and send `UNKNOWN` business process to a CSR (S06).
5. **Real integrations:** underwriting queue (S07), Guidewire mapping (S19), backoff on retry (S21), document attachment (S35), acknowledgement (S36).
6. **Platform:** Cosmos DB checkpointer, OpenTelemetry tracing with PII masking, decision log and KPI events (S22, S37, S39), Key Vault and managed identities, container image and CI pipeline (IN tickets).
7. **Evaluation:** replace the 6 synthetic samples with the labelled golden dataset (D18) and add a scored evaluation run so STP thresholds can be tuned before the shadow run.
8. **Small fixes:** make the CLI honour `FNOL_API_BASE`, update the README graph note, and generate the Pydantic model and JSON Schema from one source.
