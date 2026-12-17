# FNOL agentic workflow: development task breakdown

This breakdown follows the pipeline design in [PIPELINE_DESIGN.md](PIPELINE_DESIGN.md). It covers **development work
only**. Analysis and design sign-offs and infrastructure readiness (Azure environments, networking, Key Vault, CI/CD
platform set-up) are left out. Where a task depends on one of them, the dependency is named in the "Needs" column.

**How to read it**

* **ID**: `<epic>.<task>.<subtask>`, for example `D3.2` = epic D (validation), task 3, subtask 2.
* **State** is measured against the code on `main` at commit 3bb13c4:
  * *Done (mock)*: built and tested against the in-process mock APIs. It still needs the real API.
  * *Partial*: some of the logic exists, and the "Done when" column says what is missing.
  * *Not started*: there is no code yet.
* **Logging and audit are part of every task.** A task is not done until its new steps, decisions and external
  calls show up in the logs (`observability/logger.py`) and in the `audit_events` container
  (`observability/audit.py`). Use `log_step` on helpers, `observe_node` on graph nodes, `observe_event` for
  business events, and `Clients.audited` for API clients. Epic J only holds the shared observability work.
* **Est.** is a rough estimate in developer-days for the remaining work, including unit tests. Re-estimate once the
  external API specs arrive.
* **Owner** is blank, to be filled in at sprint planning.
* **Needs** lists the inputs from outside the team: an API spec, a sign-off or an environment.

## Summary

| Epic | Area | Tasks | Remaining est. (days) |
|---|---|---|---|
| A | Request intake and queue | 6 | 12 |
| B | Input sourcing and case assembly | 5 | 9 |
| C | Orchestrator graph and state | 6 | 10 |
| D | Validation agent and API clients | 6 | 15 |
| E | Reconciliation agent | 6 | 12 |
| F | Enrichment agent and the loop | 5 | 11 |
| G | Claim creation (Kong / Guidewire) | 5 | 11 |
| H | FNOL Express hand-off and CSR loop | 5 | 9 |
| I | Downstream actions (attachments, acknowledgement, underwriting) | 3 | 9 |
| J | Observability, audit and KPIs | 5 | 10 |
| K | API service, workers and configuration | 5 | 8 |
| L | Testing, evaluation and shadow-run tooling | 6 | 17 |
| M | AI enhancements (optional, from design §9–§10) | 6 | 19 |
| | **Total** (M is optional) | **69** | **~133 + 19** |

Order of work (critical path): **D2 / G1 real API clients → G2 Guidewire mapping → L2 end-to-end tests → L5 shadow-run
tooling.** Epics A, C, E, F and J can run in parallel with the API work because they are built against the mocks.

---

## A. Request intake and queue (`src/fnol_agent/intake/`)

| ID | Task | What to build | Done when | State | Est. | Needs | Owner |
|---|---|---|---|---|---|---|---|
| A1 | Intake request contract | | | | | | |
| A1.1 | | `IntakeRequest` model with a strict schema, transaction id format and `payload_hash` | A bad payload returns 422 with field errors | Done | 0 | | |
| A1.2 | | Align the field list with the caller (ACU/GenAI): source system values, document id list, metadata | The contract is agreed and published as OpenAPI | Partial | 1 | Caller's spec | |
| A2 | Request queue in Cosmos DB | | | | | | |
| A2.1 | | `CosmosRequestQueue`: FIFO query, ETag-conditional lease, `requeue_expired` | Covered by an integration test against the Cosmos emulator, including two workers racing for the same item | Partial | 2 | Cosmos emulator in CI | |
| A2.2 | | Indexing policy (composite index on status + `enqueued_at`) as code in `seed_cosmos.py` | The pick-up query uses the index (low RU charge measured) | Not started | 1 | | |
| A2.3 | | Optional priority lane (`HIGH` before `NORMAL`, FIFO within a lane) | Tested, and off by default | Not started | 1 | | |
| A3 | Pre-checks | | | | | | |
| A3.1 | | Stale, duplicate case, already processed, no input, case mismatch, documents pending | Each rule has a unit test | Done | 0 | | |
| A3.2 | | Email-level duplicate: the same Message-ID or content hash under a different case id | A forwarded or CC'd copy of an email is marked `DUPLICATE` | Not started | 2 | Message-ID in the extraction metadata | |
| A3.3 | | Reject a claim-status enquiry (a claim number in the subject or body) and route it to "attach to claim" | Tested with a sample enquiry email | Not started | 1.5 | | |
| A3.4 | | Back-pressure: leave requests `READY` while the Guidewire or policy circuit breaker is open | No request is parked while a breaker is open | Not started | 1 | | |
| A4 | Worker | | | | | | |
| A4.1 | | `IntakeService.process_next`/`drain`, outcome → request status, CSR callback update | Done, with tests | Done | 0 | | |
| A4.2 | | Lease renewal (heartbeat) for cases that run longer than `REQUEST_LEASE_SECONDS` | A long run is not picked up a second time | Not started | 1 | | |
| A5 | Alternative trigger | | | | | | |
| A5.1 | | Service Bus option: a listener for "case ready" that creates the request (S01) | A message on the topic becomes a `READY` request; a poison message goes to the dead-letter queue | Not started | 2 | Service Bus namespace | |
| A6 | Testing | | | | | | |
| A6.1 | | Load test of the queue: 500 requests, 3 workers, no request taken twice, FIFO order kept | Test report | Not started | 1.5 | Test environment | |

## B. Input sourcing and case assembly (`ingest.py`, `azure_cosmos.py`)

| ID | Task | What to build | Done when | State | Est. | Needs | Owner |
|---|---|---|---|---|---|---|---|
| B1 | Load the extraction JSONs | | | | | | |
| B1.1 | | `CosmosDocumentSource` reads every JSON of a case (S02) | Done | Done | 0 | | |
| B1.2 | | Optional ADLS source, for when the JSONs live in blob storage | Same tests as the folder source pass | Not started | 2 | Storage decision | |
| B2 | Schema check and dead-letter | | | | | | |
| B2.1 | | Rejected documents written to a `dead_letter` container with the reason (S03) | Each bad file can be found by case id | Not started | 1.5 | | |
| B2.2 | | Every file in a case invalid → CSR draft, not a rejected request | Tested | Partial | 1 | | |
| B2.3 | | Generate the Pydantic model from the JSON Schema (or the reverse) so the two cannot drift | A CI check fails when they differ | Not started | 1.5 | | |
| B3 | Normalisation | | | | | | |
| B3.1 | | Confirm the date, phone, ID and name rules (phone default region, date formats) and adjust them | The rules match the signed-off list | Partial | 1 | Rules sign-off | |
| B4 | Business process vote | | | | | | |
| B4.1 | | `UNKNOWN` business process → CSR, not underwriting; a mixed claim + submission email → split | Tested with a mixed email | Partial | 1.5 | | |
| B5 | Testing | | | | | | |
| B5.1 | | Unit tests for B1–B4, and fixtures for broken and partial documents | Tests pass in CI | Partial | 0.5 | | |

## C. Orchestrator graph and state (`graphs/orchestration.py`, `state.py`, `orchestrator.py`)

| ID | Task | What to build | Done when | State | Est. | Needs | Owner |
|---|---|---|---|---|---|---|---|
| C1 | State model | | | | | | |
| C1.1 | | `CaseState`, `ClaimSlot`, `LoopState`, the slot reducer, versioned golden JSON | Done | Done | 0 | | |
| C1.2 | | State size guard: move large items (all documents, API responses) to blob/Cosmos and keep references in state | A 50-document case stays under the checkpoint item size limit | Not started | 2 | | |
| C1.3 | | State schema version and migration for checkpoints of older versions | An old checkpoint resumes after a deploy | Not started | 1.5 | | |
| C2 | Routing | | | | | | |
| C2.1 | | Hub-and-spoke routing, reconciled-JSON check, claim-creation step, loop guard | Done | Done | 0 | | |
| C2.2 | | Use stored reconciled JSON from `reconciled_claims` when it is newer than the documents | Tested, including the "store unavailable" fallback | Done | 0 | | |
| C2.3 | | Process independent claim slots in parallel (LangGraph `Send`) instead of one after another | Two-claim case time roughly halves; results are the same | Not started | 2 | | |
| C3 | Checkpointing | | | | | | |
| C3.1 | | Cosmos checkpointer tested with an interrupt and resume across process restarts | Integration test against the emulator | Partial | 1.5 | Cosmos emulator | |
| C4 | Failure defaults | | | | | | |
| C4.1 | | Any unexpected exception in an agent → slot to FNOL Express or `PARKED`, never a crashed run (S38) | Fault-injection test for each agent | Partial | 1.5 | | |
| C4.2 | | Re-run `PARKED` slots (scheduled job or endpoint) once systems are back | A parked slot completes after the mock comes back | Not started | 1.5 | | |
| C5 | Replay | | | | | | |
| C5.1 | | Replay a case from the stored JSONs with a chosen rules version (S40) | The same input gives the same decisions, and changes are shown as a diff | Partial | 1 | | |
| C6 | Testing | | | | | | |
| C6.1 | | Route tests for every branch, including integrity failure, create failure and park | Tests pass | Done | 0 | | |

## D. Validation agent and API clients (`agents/validation.py`, `integrations/`)

| ID | Task | What to build | Done when | State | Est. | Needs | Owner |
|---|---|---|---|---|---|---|---|
| D1 | Checks | | | | | | |
| D1.1 | | Required fields, data quality, policy, duplicate, conflicts, STP; check results and hints | Done | Done | 0 | | |
| D1.2 | | Thresholds and required-field lists moved to the signed-off values in `app_config` | Values loaded from Cosmos, not defaults | Partial | 0.5 | Rules sign-off | |
| D1.3 | | Coverage check: the loss type is covered by the policy (coverage codes from the policy response) | A new `COVERAGE` check, with a non-retryable hint on failure | Not started | 2 | Policy API spec | |
| D1.4 | | Vehicle-on-policy check: the VIN in the claim is listed on the policy | A mismatch raises an `INVALID_DATA` / enrichment hint | Not started | 1 | Policy API spec | |
| D2 | Real API clients | | | | | | |
| D2.1 | | Policy verification client to the real spec (auth, mapping into `PolicyVerificationResponse`) | Contract test against the provider's sandbox | Not started | 2.5 | Policy API spec + sandbox | |
| D2.2 | | Claim search (duplicate) client to the real spec, including the match rule | Contract test against the sandbox | Not started | 2 | Claim search spec | |
| D2.3 | | Timeouts, retries with backoff and the circuit breaker on each client | Fault-injection tests (timeout, 429, 503) | Partial | 1.5 | | |
| D3 | Contracts | | | | | | |
| D3.1 | | Request and response models per API with `from_golden` and `REQUIRED_INPUTS` | Done | Done | 0 | | |
| D3.2 | | Contract tests that run the models against recorded sandbox responses | They run in CI | Not started | 1.5 | Sandbox recordings | |
| D4 | Hints | | | | | | |
| D4.1 | | Hint codes per check, with `retryable` and `lookup_keys` | Done | Done | 0 | | |
| D4.2 | | Hint catalogue doc for CSRs (what each code means and what to do) | Published in FNOL Express help | Not started | 0.5 | | |
| D5 | PII handling | | | | | | |
| D5.1 | | Send only the fields each API needs (minimise the payload) | Payloads checked against an allow-list | Partial | 0.5 | | |
| D6 | Testing | | | | | | |
| D6.1 | | Unit tests per check, with a table of golden JSONs and expected verdicts | 100% of the verdict paths covered | Partial | 1.5 | | |

## E. Reconciliation agent (`agents/reconciliation.py`)

| ID | Task | What to build | Done when | State | Est. | Needs | Owner |
|---|---|---|---|---|---|---|---|
| E1 | Priority configuration | | | | | | |
| E1.1 | | `DEFAULT_PRIORITY`, per-field overrides, strategy switch (`priority_first` / `weighted_score`) | Done | Done | 0 | | |
| E1.2 | | Load the signed-off priority matrix into `app_config`; validate it on load (unknown doc types fail) | A bad config is rejected with a clear error | Partial | 1 | Priority sign-off | |
| E2 | Claim grouping | | | | | | |
| E2.1 | | Group by identity fields, so AUTO and AUTO-2 become separate claims | Done | Done | 0 | | |
| E2.2 | | Undecided grouping (identity fields missing) → note for the CSR plus a confidence on the grouping | Tested with three ambiguous documents | Partial | 1.5 | | |
| E3 | Field merge and conflicts | | | | | | |
| E3.1 | | Merge, low-confidence drop, conflicts, tie-breaker hook | Done | Done | 0 | | |
| E3.2 | | Field-type aware comparison (addresses, names, amounts) before calling it a conflict | Fewer false conflicts on the labelled set | Not started | 2 | Labelled dataset | |
| E3.3 | | Strategy tuning: compare `priority_first` and `weighted_score` on the labelled set and pick the default | Report with field accuracy per strategy | Not started | 2 | Labelled dataset | |
| E4 | LLM tie-breaker and text triage | | | | | | |
| E4.1 | | Azure OpenAI tie-breaker and triage through `langchain-azure-ai`, with structured output | Tested with a recorded model response; off switch works | Partial | 2 | Foundry deployment | |
| E4.2 | | Prompt versioning and evaluation of the tie-breaker (accuracy, abstain rate) | Evaluation report | Not started | 2 | Labelled dataset | |
| E5 | Storage | | | | | | |
| E5.1 | | Every golden version stored in `reconciled_claims` by the graph | Done | Done | 0 | | |
| E6 | Testing | | | | | | |
| E6.1 | | Property tests: merge order does not change the result; every value keeps its source | Tests pass | Not started | 1.5 | | |

## F. Enrichment agent and the validation / enrichment loop (`agents/enrichment.py`, `agents/loop_control.py`)

| ID | Task | What to build | Done when | State | Est. | Needs | Owner |
|---|---|---|---|---|---|---|---|
| F1 | Planner | | | | | | |
| F1.1 | | Hint → action planning (`HINT_ACTIONS`, `ENRICHMENT_ACTIONS`), unresolved hints | Done | Done | 0 | | |
| F2 | Enrichment sources | | | | | | |
| F2.1 | | Customer data client to the real spec | Contract test against the sandbox | Not started | 2 | Customer data spec | |
| F2.2 | | Policy system as an enrichment source (insured, agency, vehicles) | New `policy_lookup` action, configured and tested | Not started | 1.5 | Policy API spec | |
| F2.3 | | VIN decode / vehicle data source for invalid or missing VINs | New action, configured and tested | Not started | 2 | VIN API choice | |
| F2.4 | | Re-read the stored documents for a missing field before calling an API | A field present in a low-ranked document is filled without an API call | Not started | 1.5 | | |
| F3 | Apply rules | | | | | | |
| F3.1 | | Fill / confirm / replace-invalid / conflict, with provenance | Done | Done | 0 | | |
| F4 | Loop guard and breakers | | | | | | |
| F4.1 | | Max 5 attempts, no progress, repeated failure, time budget, not retryable, no action | Done | Done | 0 | | |
| F4.2 | | Shared circuit-breaker state across App Service instances (Cosmos or Redis) | Two instances see the same breaker state | Not started | 2 | | |
| F4.3 | | Loop metrics: attempts per claim, stop reasons, fields filled per source | They appear in the audit run summary | Not started | 1 | | |
| F5 | Testing | | | | | | |
| F5.1 | | Loop tests for every stop reason, and fault injection on each source | Tests pass | Partial | 1 | | |

## G. Claim creation through Kong / Guidewire (`agents/claim_creation.py`, `integrations/clients.py`)

| ID | Task | What to build | Done when | State | Est. | Needs | Owner |
|---|---|---|---|---|---|---|---|
| G1 | Kong client | | | | | | |
| G1.1 | | Idempotency-Key, transaction id and correlation id headers; lookup by external ref on 5xx | Done (mock) | Done (mock) | 0 | | |
| G1.2 | | Kong authentication (OAuth2 client credentials or API key) with token caching | Calls succeed against the Kong sandbox | Not started | 1.5 | Kong spec + credentials | |
| G1.3 | | 409 "already created" handled as success; 429 handled with `Retry-After` | Tested | Not started | 1 | Kong spec | |
| G2 | Guidewire FNOL payload | | | | | | |
| G2.1 | | Map the golden JSON to the Guidewire FNOL payload (AUTO) | Guidewire accepts it in the sandbox | Partial | 3 | Guidewire contract | |
| G2.2 | | Map the golden JSON to the Guidewire FNOL payload (GL) | Guidewire accepts it in the sandbox | Partial | 2 | Guidewire contract | |
| G2.3 | | Typelist and code mapping tables (loss cause, damage area, relationship) kept in `app_config` | Codes come from config, not from code | Not started | 1.5 | Guidewire typelists | |
| G3 | Result handling | | | | | | |
| G3.1 | | Store the claim number, request and response on the slot and in `reconciled_claims` | Done | Done | 0 | | |
| G3.2 | | Outbox record for downstream consumers (claim created event) | An event is written for each claim | Not started | 1 | | |
| G4 | Failure path | | | | | | |
| G4.1 | | `CREATE_FAILED` → FNOL Express with the error, `PARKED` if FNOL Express is down | Done | Done | 0 | | |
| G5 | Testing | | | | | | |
| G5.1 | | Contract tests on recorded sandbox responses; idempotency test (same claim on re-run) | Tests pass in CI | Partial | 1 | Sandbox | |

## H. FNOL Express hand-off and CSR loop (`fnol_express_agent`, `wait_for_csr`, `/fnol-express/callback`)

| ID | Task | What to build | Done when | State | Est. | Needs | Owner |
|---|---|---|---|---|---|---|---|
| H1 | Draft creation | | | | | | |
| H1.1 | | Draft with reasons, stop reason, check results, enrichment attempts, evidence, priority, LLM summary | Done (mock) | Done (mock) | 0 | | |
| H1.2 | | FNOL Express client to the real spec (draft create, update, attachments) | Contract test against the sandbox | Not started | 2.5 | FNOL Express spec | |
| H2 | Callback | | | | | | |
| H2.1 | | Resubmit with overrides / close; 409 on an unknown or not-waiting claim | Done | Done | 0 | | |
| H2.2 | | Callback authentication (signed request or Entra ID token) and replay protection | An unsigned callback is refused | Not started | 1.5 | Auth decision | |
| H2.3 | | Field-level validation of CSR overrides (type, format) before re-validation | A bad override returns 422 | Not started | 1 | | |
| H3 | CSR re-entry | | | | | | |
| H3.1 | | CSR "attach to existing claim" action for duplicates | The documents are attached and the slot is closed | Not started | 1.5 | I1 | |
| H4 | SLA | | | | | | |
| H4.1 | | Reminder / escalation when a draft waits longer than the SLA | An event is raised after N hours | Not started | 1.5 | SLA values | |
| H5 | Testing | | | | | | |
| H5.1 | | Callback tests: resubmit, close, unknown key, double callback | Tests pass | Partial | 1 | | |

## I. Downstream actions after claim creation

| ID | Task | What to build | Done when | State | Est. | Needs | Owner |
|---|---|---|---|---|---|---|---|
| I1 | Attach documents to the claim (S35) | | | | | | |
| I1.1 | | Upload the email and attachments to the Guidewire claim (document API) | The documents are visible on the claim in the sandbox | Not started | 3 | Guidewire document API | |
| I2 | Reporter acknowledgement (S36) | | | | | | |
| I2.1 | | Send an acknowledgement with the claim number (template, channel, opt-out) | The email is sent in the test environment | Not started | 2.5 | Comms spec | |
| I3 | Underwriting route (S07) | | | | | | |
| I3.1 | | Post submissions to the underwriting queue | The submission shows up in the underwriting queue in test | Not started | 2 | Underwriting API | |
| I3.2 | | Tests for I1–I3, including failures (the claim stays created and the failure is retried) | Tests pass | Not started | 1.5 | | |

## J. Observability, audit and KPIs (`observability/`)

| ID | Task | What to build | Done when | State | Est. | Needs | Owner |
|---|---|---|---|---|---|---|---|
| J1 | Logging | | | | | | |
| J1.1 | | Structured logs for node start/end, state diff, helpers, transaction id | Done | Done | 0 | | |
| J1.3 | | Pipeline events in both the logs and the audit store: request lifecycle (`request`), routing (`decision`), loop guard (`loop_guard`), breaker changes (`circuit_breaker`); validation checks and pre-checks as logged steps; run summary with decisions, loop history and breaker events | Done, tested in `test_pipeline_events_reach_logs_and_audit` | Done | 0 | | |
| J1.4 | | Queue-level metrics: queue depth and age of the oldest READY request, logged by the worker every poll | Values appear in the logs and on the dashboard | Not started | 1 | | |
| J1.5 | | Breaker events raised outside a case run (worker start-up probes) written to a `system` partition instead of being logged only | Queryable by API name | Not started | 0.5 | | |
| J1.2 | | Export to Application Insights via OpenTelemetry (traces with run id as the trace id) | One trace per run in App Insights | Not started | 2 | App Insights resource | |
| J2 | Audit | | | | | | |
| J2.1 | | Audit events: agent time, input/output, tokens, API latency, request/response, retries | Done | Done | 0 | | |
| J2.2 | | PII masking in audit payloads and logs (rules, or Azure AI Language PII) (S39) | No raw phone, email or name in stored events | Not started | 2 | PII rules | |
| J3 | KPIs (S37) | | | | | | |
| J3.1 | | KPI events per case: STP rate, time to claim, loop attempts, CSR hand-off reason | Queryable from the audit container | Partial | 1.5 | KPI list | |
| J3.2 | | KPI workbook or dashboard queries (Cosmos / Log Analytics) | Dashboard shows the pilot KPIs | Not started | 1.5 | | |
| J4 | Alerts | | | | | | |
| J4.1 | | Alerts on an open circuit breaker, queue age, parked slots and the error rate | Alert rules as code | Not started | 1 | | |
| J5 | Testing | | | | | | |
| J5.1 | | Tests that the audit events and KPI events are complete for each route | Tests pass for request, decision, loop guard and breaker events; KPI events still to add with J3.1 | Partial | 0.5 | | |

## K. API service, workers and configuration (`api.py`, `settings.py`, `config.py`)

| ID | Task | What to build | Done when | State | Est. | Needs | Owner |
|---|---|---|---|---|---|---|---|
| K1 | API | | | | | | |
| K1.1 | | Request, case, claim, audit and callback endpoints | Done | Done | 0 | | |
| K1.2 | | API authentication (Entra ID / APIM) and role checks (caller, CSR, admin) | Unauthenticated calls are refused | Not started | 2 | Auth decision | |
| K1.3 | | OpenAPI spec published with examples for each endpoint | The spec file is in the repo | Partial | 1 | | |
| K2 | Worker hosting | | | | | | |
| K2.1 | | Run the worker as a separate WebJob / Container App instead of a thread in the web app | Scales separately from the API | Not started | 2 | Hosting decision | |
| K3 | Configuration | | | | | | |
| K3.1 | | Business rules in `app_config` with a version, a change log and validation on reload | A rule change is audited with who and when | Partial | 1.5 | | |
| K4 | Secrets | | | | | | |
| K4.1 | | Read API credentials from Key Vault through managed identity | No secret in app settings | Not started | 1 | Key Vault | |
| K5 | Testing | | | | | | |
| K5.1 | | API tests for auth, validation errors and the health endpoint | Tests pass | Partial | 0.5 | | |

## L. Testing, evaluation and shadow-run tooling

| ID | Task | What to build | Done when | State | Est. | Needs | Owner |
|---|---|---|---|---|---|---|---|
| L1 | Test data | | | | | | |
| L1.1 | | Turn the labelled golden dataset into fixtures (input JSONs + expected golden JSON + expected route) | Fixtures for every use case UC01–UC20 | Not started | 3 | Labelled dataset | |
| L2 | End-to-end tests | | | | | | |
| L2.1 | | E2E suite against the sandbox APIs: intake → claim created / CSR draft | Suite runs nightly in the test environment | Not started | 4 | Sandboxes | |
| L2.2 | | Failure E2E: each API down, slow and returning errors | The expected park / CSR routes are confirmed | Not started | 2 | | |
| L3 | Evaluation harness | | | | | | |
| L3.1 | | Scored run: field accuracy, route accuracy, STP rate, false STP rate per rule version | Report generated per run | Not started | 3 | L1.1 | |
| L4 | Performance | | | | | | |
| L4.1 | | Throughput and latency test (cases per hour, p95 per agent) | Performance test report | Not started | 2 | Test environment | |
| L5 | Shadow run | | | | | | |
| L5.1 | | Shadow mode: run without creating claims (`FNOL_SHADOW=on`) and store what would have happened | No call to Kong in shadow mode | Not started | 1.5 | | |
| L5.2 | | Comparison report: the agent's decision vs the CSR's actual claim | Weekly report of agreement per field and route | Not started | 1.5 | CSR claim export | |
| L6 | CI | | | | | | |
| L6.1 | | Test, lint and type-check pipeline with the Cosmos emulator | Green build required to merge | Not started | 0 | (infra) | |

## M. AI enhancements (optional, documented in design §9–§10, not built)

| ID | Task | What to build | Done when | State | Est. | Needs | Owner |
|---|---|---|---|---|---|---|---|
| M1 | Orchestrator advisor | LLM recommends the next step only among the legal moves; the rule wins on disagreement; behind a flag | Disagreements are logged and reviewed on the labelled set | Not started | 3 | Foundry | |
| M2 | Semantic equivalence | LLM / embeddings to compare addresses and free text before declaring a conflict | False conflict rate down on the labelled set | Not started | 3 | Foundry | |
| M3 | Health text analysis | Text Analytics for Health on injury descriptions → severity and body part for triage | Triage accuracy measured | Not started | 3 | Azure AI Language | |
| M4 | Loss cause classification | Custom text classification or LLM over a fixed list of Guidewire loss-cause codes | Code accuracy on the labelled set | Not started | 4 | Labelled codes | |
| M5 | LLM enrichment planner | LLM tool-calling over the registered enrichment APIs for hints not in `HINT_ACTIONS` | New hint types handled; every value cited | Not started | 4 | Foundry | |
| M6 | PII redaction service | Azure AI Language PII (synthetic replacement) before logging and before non-PII APIs | Replaces the rule-based masking in J2.2 | Not started | 2 | Azure AI Language | |
