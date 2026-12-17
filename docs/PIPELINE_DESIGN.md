# FNOL pipeline design: intake to claim creation

This document describes the redesigned flow, from the moment a request reaches the API to the claim being
created in Guidewire (through Kong) or handed to a CSR in FNOL Express. Every section names the code that
implements it. Section 9 and section 10 are **suggestions only**: they describe where LLM reasoning and Azure AI
Language could make the validation and enrichment agents more robust, and are deliberately not implemented.

| § | Topic | Code |
|---|---|---|
| 1 | Intake: schema check, request queue, FIFO, statuses, pre-checks | `intake/` |
| 2 | Flow overview (orchestrator hub and agents) | `graphs/orchestration.py` |
| 3 | State design | `state.py`, `models.py` |
| 4 | Reconciliation: priority, scoring, multi-LOB grouping, conflicts | `agents/reconciliation.py`, `config.py` |
| 5 | Orchestrator decisions and the reconciled-JSON check | `graphs/orchestration.py` |
| 6 | Validation data flow and API contracts | `agents/validation.py`, `integrations/contracts.py` |
| 7 | Claim creation through Kong | `agents/claim_creation.py` |
| 8 | Enrichment planning and the validation/enrichment loop guard | `agents/enrichment.py`, `agents/loop_control.py`, `integrations/resilience.py` |
| 8a | Logging and audit across the pipeline | `observability/`, used by every module |
| 9 | Suggested: LLM reasoning in the orchestrator | not implemented |
| 10 | Suggested: LLM and Azure AI Language for validation and enrichment | not implemented |

---

## 1. Intake and the request queue

### 1.1 Request contract

`POST /requests` takes an `IntakeRequest` (`intake/models.py`). The schema is strict (`extra="forbid"`), so a typo
in a field name fails with HTTP 422 instead of being silently dropped.

| Field | Required | Notes |
|---|---|---|
| `transaction_id` | yes | Caller's unique id, `^[A-Za-z0-9][A-Za-z0-9._:-]{2,63}$`. Sending it again is idempotent (HTTP 200 with the stored record). |
| `case_id` | yes | One email = one case. The extraction JSONs carry the same id. |
| `submitted_at` | no | Timezone-aware timestamp, defaults to now. Used by the stale-request check. |
| `source_system` | no | `ACU`, `GENAI`, `EMAIL_GATEWAY` or `MANUAL`. |
| `document_ids` | no | Documents the caller expects. Missing ones defer the request (§1.4). |
| `case_ref` | no | Where the JSONs live (folder path in dev; defaults to `case_id`). |
| `priority` | no | `NORMAL` or `HIGH` (kept for a later priority lane; the queue is FIFO today). |
| `metadata` | no | Free-form, stored as is. |

The response is `202 Accepted` with the `RequestRecord`. The caller polls `GET /requests/{transaction_id}`.

### 1.2 Request statuses

| Status | Meaning | Final? |
|---|---|---|
| `READY` | Queued, waiting for a worker (also: deferred, or put back after a crash). | no |
| `IN_PROGRESS` | Leased by a worker; agents are running. | no |
| `WAITING` | At least one claim of the case is with a CSR in FNOL Express. | no |
| `CLAIM_CREATED` | Every claim of the case was created in Guidewire. | yes |
| `PARTIALLY_CREATED` | Some claims created, the others closed by a CSR or parked. *(added: one email can hold several claims)* | yes |
| `CLAIM_FAILED` | No claim created: closed by CSR, parked because systems were down, or a processing error after 3 attempts. | yes |
| `REJECTED` | Failed a pre-check, or the case is not a claim (submission, unusable input). | yes |
| `DUPLICATE` | The same case is already being processed or already produced its claims. | yes |

Every change is appended to `history` with a timestamp and reason; `reason_code` holds the machine-readable code
(`STALE_REQUEST`, `DUPLICATE_CASE`, `AWAITING_CSR`, ...).

### 1.3 The queue (Cosmos container `request_queue`, partition key `/transaction_id`)

* **FIFO pick-up**: `SELECT TOP 20 * FROM c WHERE c.status='READY' AND c.available_at <= @now ORDER BY c.enqueued_at`.
* **Atomic lease**: the worker replaces the item with `status=IN_PROGRESS`, `lease_until`, `worker_id` using the
  item's ETag (`if_match`). If another worker got there first Cosmos returns 412 and the worker tries the next item.
  Several App Service instances can therefore work the queue safely without a separate broker.
* **Crash recovery**: `requeue_expired()` puts back any `IN_PROGRESS` item whose lease (`REQUEST_LEASE_SECONDS`,
  600 s) has passed. Because the graph checkpoints per case and claim creation is idempotent, re-running is safe.
* **Workers**: `FNOL_WORKER=on` runs a polling worker thread inside the web app; or call
  `POST /requests/process-next` from an Azure Function timer. `IntakeService.drain()` works the queue in tests.
* **Index**: add a composite index on `(status ASC, enqueued_at ASC)` for the pick-up query.

*Alternative if volume grows*: put only the `transaction_id` on an Azure Service Bus queue (sessions keyed on
`case_id` give per-case ordering and built-in dead-lettering) and keep the Cosmos record as the status store.
The `RequestQueue` protocol is small enough to swap.

### 1.4 Pre-checks when a request is picked up (`intake/prechecks.py`)

Run in this order, cheapest and most certain first. Each returns a decision or lets the request through.

| Code | Rule | Outcome |
|---|---|---|
| `STALE_REQUEST` | Submitted more than `REQUEST_MAX_AGE_HOURS` (72) ago. | `REJECTED` |
| `DUPLICATE_CASE` | Another request for the same `case_id` is in progress, waiting, or created claims. | `DUPLICATE` (`duplicate_of` = that transaction) |
| `ALREADY_PROCESSED` | The reconciled store shows every claim of the case already `CLAIM_CREATED`. | `DUPLICATE` |
| `NO_INPUT` | Neither reconciled JSONs nor extraction JSONs exist for the case. | `REJECTED` |
| `CASE_MISMATCH` | The documents found carry a different `case_id`. | `REJECTED` |
| `DOCUMENTS_PENDING` | `document_ids` lists documents not extracted yet. | stays `READY`, retried after 60 s; after 5 deferrals `REJECTED` (`DOCUMENTS_MISSING`) |

The schema check itself happens earlier, at `POST /requests`, and the idempotent `transaction_id` covers exact
resends.

**Other real-time rejection reasons worth adding** once the data is available:

* **Same email, different case id**: hash the email's `Message-ID` (or body + attachment hashes) and reject a second
  case for the same email. `IntakeRequest.payload_hash()` is already stored for this.
* **Sender block list / not a customer channel**: spam, internal test mailboxes, auto-replies ("out of office").
* **Not an FNOL**: status enquiry or correspondence on an existing claim (a claim number in the subject line).
  Route to "attach to claim" instead of creating a new one.
* **Policy not ours**: a policy number pattern that belongs to another carrier or a run-off book.
* **Extraction failed for every document**, or every document is below a minimum classification confidence.
* **Embargo / sanctions hit** on the insured or claimant (if compliance screening is required at FNOL).
* **Back-pressure**: if Guidewire or the policy API breaker is open (§8.3), leave requests `READY` instead of
  starting work that will only park.

### 1.5 From the case outcome to the request status (`intake/service.py: status_for`)

`WAITING_FOR_CSR → WAITING`; `ROUTED_OUT_*` / `MANUAL_REVIEW_*` → `REJECTED`; all claims created →
`CLAIM_CREATED`; some → `PARTIALLY_CREATED`; none → `CLAIM_FAILED`. When a CSR resubmits or closes a claim
(`POST /fnol-express/callback`) the waiting request is moved on with the new outcome.

---

## 2. Flow overview

```
POST /requests ─► request_queue (READY) ─► worker (FIFO lease, pre-checks) ─► orchestrator graph
                                                                                    │
receive ──► ORCHESTRATOR ◄───────────────────────────────────────────────────────────┐
             │ reconciled JSON in store?  yes ─ skip reconciliation                   │
             │ not reconciled                 ─► reconciliation_agent ────────────────┤
             │ golden JSON fails integrity    ─► fnol_express_agent ──────────────────┤
             │ NEW / ENRICHED / RESUBMITTED   ─► validation_agent ────────────────────┤
             │ VALIDATED                      ─► claim_creation_agent (Kong) ─────────┤
             │ VALIDATION_FAILED, guard OK    ─► enrichment_agent ────────────────────┤
             │ VALIDATION_FAILED, guard stops ─► fnol_express_agent ──────────────────┤
             │ waiting on CSR                 ─► wait_for_csr (interrupt) ────────────┘
             └ all settled ─► finish
```

Agents are plain functions that return a **patch**; they never write to the store, call each other or decide what
runs next. The graph does the rest around every node:

* merges the patch into the state (the `claims` reducer merges per claim slot, `history` appends);
* checkpoints the state (Cosmos `checkpoints`, thread id = `case_id`), so a crash resumes at the last node;
* stores every new golden JSON version in `reconciled_claims` (`persisted` wrapper);
* logs node start/end with the state diff, and writes audit events (`observe_node`).

So the reconciliation agent only reconciles: storing the result and acknowledging the orchestrator is the
graph's job (an edge back to the hub plus the persist wrapper).

---

## 3. State design (`state.py`)

One `CaseState` per case (one email). It is a LangGraph `TypedDict`; anything that must survive a restart is in it.

```text
CaseState
├── request: RequestInfo          transaction_id, case_id, case_ref, received_at
├── case_ref, case_id
├── input_mode                    "reconciled" (taken from the store / request) | "extracted"
├── documents: [ExtractionDocument]   only when reconciling from extraction JSONs
├── document_errors               documents rejected by schema validation
├── business_process              CLAIM | SUBMISSION | ... (vote across documents)
├── reconciled: bool
├── claims: {slot: ClaimSlot}     reducer merge_claims: an agent patches one slot only
├── active                        slot the orchestrator handed to the current agent
├── next                          orchestrator's routing decision
├── status                        case status (RECEIVED, COMPLETED, PARKED, ...)
└── history: [str]                append-only, human-readable trail (operator.add)

ClaimSlot  (key "AUTO", "GL", "AUTO-2", ...)
├── claim_key, lob, stage          stage = RECONCILED | STORED | ENRICHED | CSR_RESUBMITTED ...
├── golden                         the reconciled JSON (GoldenClaim): fields with value, confidence,
│                                  chosen_by and every candidate with its source document
├── status                         NEW → VALIDATED | VALIDATION_FAILED → ENRICHED → ... → CLAIM_CREATED |
│                                  AWAITING_CSR → RESUBMITTED | CLOSED_BY_CSR ; PARKED
├── integrity                      result of the orchestrator's reconciled-JSON check (§5)
├── validation                     last ValidationResult: verdict, checks[] (request + response per API),
│                                  hints[] for enrichment
├── verdict, fields, reasons, duplicate_of     short form used for routing and the CSR draft
├── enrichment: [EnrichmentAttempt]            every attempt: hints, calls (request, status, filled,
│                                              confirmed, conflicts), unresolved, changed
├── loop: LoopState               iteration, started_at, fingerprints[], stop_reason
├── retries
├── claim                         Kong request + response (or error)
├── claim_number, draft_id, fnol_express, summary, parked_reason
```

Design choices:

* **Slot per claim, not per LOB**: one email can report two auto accidents; slots are `AUTO`, `AUTO-2`.
  `split_claim_key("EM-1001-AUTO-2") == ("EM-1001", "AUTO-2")`.
* **Everything an API returned is kept** (`validation.checks[].request/response`, `enrichment[].calls`), so a CSR or
  auditor can see why a value changed, and the loop guard can compare iterations.
* **Big payloads stay out of the logs**: the logger and auditor get a *view* of the state (`case_view`,
  `claim_view`) instead of every document.
* **Golden JSON is versioned** (`version` +1 on every enrichment or CSR change) and each version is stored in
  `reconciled_claims` as `{claim_key}-v{version}`.

---

## 4. Reconciliation

Input: N extraction JSONs with the same schema but different values (one per attachment plus the email body), each
with a document classification and confidence, an LOB tag and per-field confidences.
Output: one golden JSON per claim found in the email.

### 4.1 Steps (`agents/reconciliation.py`)

1. **Business process vote** (`decide_business_process`): weighted by classification confidence; claim anchors
   (ACORD 1/2/3) and submission anchors (ACORD 125/126/...) carry more weight.
2. **Bucket by LOB** (`bucket_by_lob`): each document goes to the LOB it is tagged with. A tag below
   `LOB_MIN_CONFIDENCE` (0.60) makes the document **shared context**, offered to every LOB. Vehicle evidence
   (photos, dashcam, repair estimate) tagged GL but in an email with an Auto anchor is moved to AUTO.
3. **Group into claims inside a LOB** (`group_claims`): documents are grouped by an identity made of
   `CLAIM_IDENTITY_FIELDS` (AUTO: policy number, date of loss, VIN; GL: policy number, date of loss, claimant).
   Two documents are the same claim unless a field both have **differs**; a missing field never splits.
   Anchors (ACORD forms) seed the groups; other documents join the group they match, or the first group when they
   match more than one or none (noted in history for the CSR).
4. **Merge each field** (`merge_field`) with the configured strategy (§4.2).
5. **Detect conflicts**: a different value at or above `CONFLICT_MIN_CONFIDENCE` from a non-email source becomes a
   `Conflict` with every candidate and a recommended value. The LLM tie-breaker (§4.4) may resolve it.
6. **Text triage**: free text is read for injury, fatality and attorney signals (rules + LLM; it can only add flags).

### 4.2 Configurable document priority and strategies (`config.py`)

```python
DEFAULT_PRIORITY = ["ACORD_2", "ACORD_3", "ACORD_1", "POLICE_REPORT", "MEDICAL_REPORT", "REPAIR_ESTIMATE", ...,
                    "EMAIL_BODY"]
FIELD_PRIORITY_OVERRIDES = {"date_of_loss": ["POLICE_REPORT", "ACORD_2", ...],
                            "injury_description": ["MEDICAL_REPORT", ...], ...}
RECONCILIATION_STRATEGY = "priority_first"     # or "weighted_score"
PRIORITY_DECAY = 0.85
MIN_CANDIDATE_CONFIDENCE = 0.30
```

All of these can be changed without a deploy through the Cosmos `app_config` document (`/admin/config/reload`).
For "email body > ACORD > police report", set `DEFAULT_PRIORITY = ["EMAIL_BODY", "ACORD_2", "POLICE_REPORT", ...]`.
Per-field overrides win over the default list (e.g. the police report is the best source for the date of loss even
if the ACORD form is best for everything else).

* **`priority_first`** (default, easiest to explain to auditors): the highest-ranked document type that has the
  field wins; confidence only breaks ties within the same rank.
* **`weighted_score`**: each distinct value scores
  `Σ over sources that agree ( PRIORITY_DECAY ** rank × field confidence × classification confidence )`.
  Two lower-ranked documents that agree can outvote one higher-ranked document that is unsure.
  `chosen_by = "weighted_score"` is recorded on the field.

Values below `MIN_CANDIDATE_CONFIDENCE` are dropped as noise but stay visible as candidates. Every golden field
keeps all candidates with document id, source type and evidence URI.

### 4.3 Conflict resolution rules (in order)

1. A CSR override (resubmission) always wins (`status="csr_override"`).
2. Values that only differ in format are not conflicts (dates, phone numbers, case and spacing are normalised).
3. Free-text fields never conflict; the best-ranked text is kept and others are kept as candidates.
4. Strategy result (§4.2). If the runner-up is from a non-email source with confidence ≥ 0.90 the field is a
   conflict.
5. LLM tie-breaker (`LLM_TIE_BREAKER`): picks one of the cited candidates, with reasoning, only if its own confidence
   ≥ `LLM_TIE_BREAK_MIN_CONFIDENCE`; otherwise the conflict stays for validation (→ CSR).
6. Enrichment can later confirm or replace a value from the system of record (§8).

### 4.4 Where LLM reasoning or Azure AI Language helps reconciliation

* **Already implemented**: LLM tie-breaker on conflicts (must choose a cited candidate), LLM text triage of free
  text (can only add flags), LLM CSR summary.
* **Suggested**:
  * *Semantic equivalence* of free text and addresses ("Main St & 5th" vs "5th Ave / Main Street") with an LLM or
    embeddings, before calling it a conflict.
  * *Claim grouping when identity fields are missing*: ask the LLM whether two documents describe the same incident
    (same vehicle, same place, same time) with a structured yes/no + evidence answer, used only when the
    deterministic grouping is undecided.
  * *Azure AI Language custom text classification* to re-check a low-confidence document type or LOB tag before
    bucketing.
  * *Azure AI Language NER / PII* to normalise names, dates and addresses from the email body (the least reliable
    source).

---

## 5. Orchestrator decisions

### 5.1 Is the golden JSON usable? (`reconciliation.check_reconciled`)

Run once when a golden JSON first reaches the hub, whether it came from reconciliation, from the
`reconciled_claims` container or with the request. Cheap structural checks:

* known LOB, at least one field, `version ≥ 1`;
* source document ids listed (evidence trail);
* policy number or insured name present (the policy can be identified);
* every field marked `conflict` is listed in `conflicts`.

A failure sends the slot to FNOL Express with the issues as reasons. In `receive`, a stored reconciled JSON that
fails the check is ignored and the case is reconciled again from the extraction JSONs.

### 5.2 Routing rules

Deterministic and ordered (see §2). The orchestrator works one slot at a time, in slot order, and records the
reason for every decision in `history` (`ORCHESTRATOR -> validation_agent [AUTO]: reconciled JSON v1 ready (NEW)`).

---

## 6. Validation data flow and contracts

The validation agent does not work on the golden JSON directly with ad-hoc dicts. For each external API there is a
typed request model with a `from_golden(g)` builder and a typed response model (`integrations/contracts.py`):

| Check | Request (fields taken from the golden JSON) | Response used |
|---|---|---|
| `REQUIRED_FIELDS` | – | – (minimum attributes per LOB) |
| `DATA_QUALITY` | – | – (VIN format and check digit, date not in the future, ...) |
| `POLICY_VERIFICATION` | `PolicyVerificationRequest{policy_number, date_of_loss, lob}` | `PolicyVerificationResponse{status, effective, expiry, insured, vehicles}`; `in_force(date_of_loss)` |
| `DUPLICATE_SEARCH` | `DuplicateSearchRequest{policy_number, date_of_loss}` | `DuplicateSearchResponse{matches: [ExistingClaim]}` |
| `CONFLICTS` | – | – (unresolved conflicts from reconciliation) |
| `STP` | – | – (confidence, triage flags, email-only share) |

`REQUIRED_INPUTS` names the golden fields each request needs. If they are missing the check is `SKIPPED`
(code `MISSING_INPUT`) instead of calling the API with a half-empty payload.

Each check produces a `CheckResult`:

```json
{"check": "POLICY_VERIFICATION", "status": "FAIL", "code": "POLICY_INVALID",
 "message": "policy PA-1 is LAPSED", "fields": ["policy_number"],
 "request": {"policy_number": "PA-1", "date_of_loss": "2026-03-02", "lob": "AUTO"},
 "response": {"status": "LAPSED", "effective": "...", "expiry": "..."},
 "hints": [{"code": "POLICY_INVALID", "field": "policy_number", "retryable": false}]}
```

The `ValidationResult` aggregates the checks: `verdict` by precedence
`INVALID > DUPLICATE > CONFLICT > MISSING_REQUIRED > TRIAGE_REQUIRED / LOW_CONFIDENCE > PASS`, plus `checks`,
`hints`, `missing` and `fingerprint()` (verdict + sorted `code:field` of the hints, used by the loop guard).

**Hints** are validation's feedback to enrichment:

| Hint code | Raised when | Retryable |
|---|---|---|
| `MISSING_FIELD` | a required field is empty | yes if an enrichment action provides it |
| `LOW_CONFIDENCE` | a required field is below `STP_MIN_FIELD_CONFIDENCE` | yes |
| `EMAIL_ONLY` | too many required fields come only from the email body | yes |
| `INVALID_FORMAT` | e.g. a VIN with a bad check digit | yes (value can be replaced) |
| `INVALID_DATA`, `POLICY_NOT_FOUND`, `POLICY_INVALID`, `DUPLICATE`, `CONFLICT`, `TRIAGE` | | no (a person decides) |

Validation never creates the claim; that is now a separate agent (§7).

---

## 7. Claim creation through Kong (`agents/claim_creation.py`)

```
POST {KONG_BASE}/claims/v1/fnol
Headers:
  Idempotency-Key:  {claim_key}            e.g. EM-1002-AUTO  (same key on every retry and re-run)
  X-Transaction-Id: {transaction_id}       from the intake request
  X-Correlation-Id: {run_id}               ties Kong / Guidewire logs to our audit events
  Authorization:    Bearer <Kong OAuth2 client-credentials token>   (or apikey header, per Kong plugin)
Body: ClaimCreationRequest
  {"external_ref": "EM-1002-AUTO", "lob": "AUTO", "policy_number": "...", "date_of_loss": "...",
   "payload": { Guidewire FNOL payload built from the golden JSON }}
201/200: ClaimCreationResponse {"claim_number": "CLM-AU-001001", "external_ref": "...", "status": "OPEN"}
502/503/504 or timeout: the claim may exist, so it is first looked up by external_ref
         (GET ...?externalRef=; success is marked `recovered_after`), then retried up to GW_MAX_RETRIES
         with backoff; the per-API circuit breaker opens after repeated failures
other 4xx: contract error -> CREATE_FAILED, slot to FNOL Express with the error
409 (to agree with the Kong team): "already created for this Idempotency-Key" returning the claim number,
         to be treated as success. Not handled in code yet; today the external_ref lookup covers it.
```

On failure the slot goes to FNOL Express with verdict `CREATE_FAILED`; if FNOL Express is down too it is `PARKED`.

---

## 8. Enrichment and the validation / enrichment loop

### 8.1 Planning from hints (`enrichment.plan`)

```python
HINT_ACTIONS = {"MISSING_FIELD": ["customer_lookup"], "LOW_CONFIDENCE": ["customer_lookup"],
                "EMAIL_ONLY": ["customer_lookup"], "INVALID_FORMAT": ["customer_lookup"]}
ENRICHMENT_ACTIONS = {"customer_lookup": {"client": "customer", "method": "lookup",
                      "inputs": ["policy_number"],
                      "provides": {"insured_name": "insured_name", "insured_phone": "insured_phone", ...}}}
```

For each retryable hint the planner picks the first action that (a) is listed for the hint code, (b) provides the
hinted field and (c) has all its `inputs` available in the golden JSON. Hints are grouped per action so one call
answers several hints. Hints nobody can answer are `unresolved` (the loop guard then stops at once with
`NO_ACTIONABLE_HINT`). Adding a new enrichment API (DMV/VIN decode, agency directory, prior-claims history) is
configuration plus a client method.

### 8.2 Calling and applying (`enrichment.run`)

For each planned action: build the request from the golden JSON inputs, call the API, parse the response through its
contract, and apply each provided field:

* **fill** an empty field (`chosen_by="enrichment:customer_lookup"`, confidence 1.0, candidate with the API as source);
* **confirm** an existing equal value (raises its confidence; not counted as a change if it was already confirmed);
* **replace** a value flagged `INVALID_FORMAT`;
* otherwise record a **conflict** for the CSR (enrichment never silently overwrites document evidence).

The result is an `EnrichmentAttempt` (iteration, hints, calls with request/status/filled/confirmed/conflicts,
unresolved, `changed`). If anything changed the golden JSON version goes up and the slot goes back to validation
as `ENRICHED`.

### 8.3 Loop control and circuit breakers

**Per-claim loop guard** (`agents/loop_control.stop_reason`, checked by the orchestrator before every enrichment):

| Stop reason | Rule |
|---|---|
| `SYSTEM_UNAVAILABLE` | an API was down or is still a placeholder |
| `NOT_RETRYABLE` | the verdict cannot be fixed by enrichment (duplicate, triage, policy lapsed, invalid data) |
| `NO_ACTIONABLE_HINT` | no enrichment action can provide any failed field |
| `MAX_RETRIES` | `MAX_RETRIES` (5) attempts done |
| `NO_PROGRESS` | the last attempt changed nothing (`STOP_ON_NO_PROGRESS`) |
| `REPEATED_FAILURE` | the same validation fingerprint `LOOP_REPEAT_LIMIT` (2) times in a row |
| `TIME_BUDGET` | the loop has run longer than `LOOP_MAX_SECONDS` (300 s) |

The reason is stored in `loop.stop_reason`, shown to the CSR on the FNOL Express draft, and audited. The loop
counter lives in the checkpointed state, so a restart cannot reset it. A CSR resubmission starts a fresh loop.

**Per-API circuit breaker** (`integrations/resilience.py`), process-wide and shared by all cases a worker handles:
after `BREAKER_FAILURE_THRESHOLD` (5) consecutive failures the breaker opens and calls fail fast with
`CircuitOpen` for `BREAKER_RESET_SECONDS` (60 s); then one trial call (half-open) closes it again on success.
A placeholder API (`IntegrationPending`) is not counted as an outage. `GET /health` shows every breaker's state.
For several App Service instances, the same pattern can be backed by a shared store, or by Azure API Management /
Kong circuit breaking in front of the APIs.

---

## 8a. Logging and audit across the pipeline

Every step of the flow appears in the logs (`fnol_agent` logger, JSON in Azure) and in the `audit_events` container.
Each log line carries `transaction_id`, `case_id` and `run_id` where they apply, so you can follow one request from
intake to claim.

| Where | Log line | Audit event (`type`) |
|---|---|---|
| Intake: submitted, picked, pre-check decision, processing error, final status | `REQUEST TX-1 IN_PROGRESS: picked by ... (attempt 1, waited 0.2 s)` | `request` (name = status, `reason_code`, `worker_id`, `attempt`, `result`) |
| Pre-checks, validation checks, loop guard, helpers | `STEP START/END check precheck.stale ok in 0.1 ms` (DEBUG) | inside the agent's `node` event |
| Graph run | `RUN START run_case` … `RUN END ok in 60 ms: receive > orchestrator > ...` | `run` with a summary (time per agent, tokens, API calls, retries, decisions, loop history, breaker events) |
| Every node | `NODE START/END`, state diff | `node` (input view, output patch, duration, status) |
| Orchestrator routing | `ROUTE orchestrator -> validation_agent \| reason` | `decision` (next agent, claim key, reason, slot status) |
| Validation / enrichment loop | `LOOP GUARD [AUTO] stop: MAX_RETRIES ... (attempt 5/5, verdict ...)` | `loop_guard` (continue/stop, iteration, reason, verdict, last fingerprints) |
| External APIs (policy, claims search, customer data, Kong, FNOL Express) | `STEP ... tool` | `tool` and `api_call` (request, response, latency, status), `retry` |
| Circuit breakers | `CIRCUIT policy opened after 5 consecutive failures` (WARNING) | `circuit_breaker` (opened, rejected, half_open, closed; API, failures) |
| LLM calls | — | `llm_call` (model, tokens, latency, input, output) |

`GET /cases/{case_id}/audit?type=request&type=decision` returns a case's request history and routing decisions.
Payloads go through `PayloadPolicy` (secrets masked, size capped; `FNOL_AUDIT_CAPTURE_PAYLOADS=false` keeps only
timings and statuses). PII masking is a planned task (J2.2).

---

## 9. Suggestion: LLM reasoning in the orchestrator (not implemented)

The flow is deterministic and should stay that way for the routing itself (auditability, repeatability, cost).
LLM reasoning fits *beside* the routing, not instead of it:

* **Advisor, not driver**: on the uncertain branches only (a golden JSON that passes the structural check but looks
  odd; a failed validation where a hint is ambiguous), ask the model for a structured recommendation
  `{"next": one of [allowed agents], "reason": "...", "confidence": 0.x}`. The allowed list is computed by the
  deterministic rules, so the model can only choose among legal moves. Below a confidence threshold, or on any
  disagreement with the rules, the rule wins and the disagreement is logged for review.
* **Plausibility check of the golden JSON**: "Does the loss description match the damage area and the vehicle?
  Is the date of loss plausible given the email date?" Output: a list of concerns that become `TRIAGE` reasons.
* **Explaining decisions**: generate a one-paragraph summary of the case route for the CSR and the auditor (already
  done for FNOL Express drafts).
* Use LangGraph's `Command(goto=...)` from a small "advisor" node if this is ever turned on; keep it behind a
  config flag and audit every call (the auditor already records tokens and latency).

---

## 10. Suggestion: LLM and Azure AI Language for validation and enrichment (not implemented)

### 10.1 Validation agent

| Idea | Service | Value |
|---|---|---|
| Normalise and compare free text (addresses, names) before declaring a mismatch with the policy | Azure AI Language **NER** + LLM equivalence | Fewer false `CONFLICT` / policy mismatches |
| Detect PII and redact before sending to non-PII APIs and before logging | Azure AI Language **PII detection** (synthetic replacement, GA 2026) | Compliance; safer audit payloads |
| Read injury descriptions for severity, body part, treatment | **Text Analytics for Health** | Better `TRIAGE` decisions and routing to a bodily-injury adjuster |
| Classify the loss cause (rear-end, hail, slip and fall) into Guidewire codes | **Custom text classification** or LLM with a fixed code list | Fills loss-cause codes needed by Guidewire |
| Fraud/consistency signals (dates, story vs. damage) | LLM with a checklist prompt, structured output | Raises a flag for SIU review, never blocks |
| Sentiment / urgency of the email | Azure AI Language **sentiment** | Priority on the FNOL Express draft |
| Language detection + translation of non-English emails | Language detection + Azure Translator | Extraction and rules work on one language |

### 10.2 Enrichment agent

| Idea | Service | Value |
|---|---|---|
| Choose the enrichment action and build its request when the hint is not covered by `HINT_ACTIONS` | LLM tool-calling over the registered enrichment APIs (tools = `ENRICHMENT_ACTIONS`) | New hint types handled without code; still limited to registered APIs |
| Parse loosely structured API responses (notes, free-text addresses) into golden fields | LLM structured output, or **custom NER** | More fields filled per call |
| Decide between an API value and a document value when they disagree | LLM with both cited candidates (same pattern as the reconciliation tie-breaker) | Fewer conflicts sent to CSR |
| Search the email body and attachments again for a missing field before calling an API | LLM extraction over the stored documents | Cheaper than an API call; keeps evidence |
| Fuzzy matching of names / VINs against policy data | Azure AI Language **entity linking** or embeddings | Fixes OCR errors (e.g. `O` vs `0` in a VIN) |

**Guard rails for any of these**: the model must cite a source (document id or API response) for every value; its
output goes through the same contracts and the same validation; confidences from the model are capped below
document evidence; every call is audited (tokens, latency, input/output) and can be switched off per feature in
`app_config`; the deterministic loop guard (§8.3) still bounds the loop.
