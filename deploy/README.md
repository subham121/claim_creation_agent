# Deploying to Azure App Service

The app is a FastAPI service (`fnol_agent.api:app`) on App Service for Linux, Python 3.11. It reads
extraction JSONs and business rules from Cosmos DB, keeps paused workflows in Cosmos DB, and calls an
Azure OpenAI model deployed in a Microsoft Foundry project through `langchain-azure-ai`. Everything
authenticates with the web app's system-assigned managed identity; no keys are needed.

Replace the `<...>` values. These commands are a starting point for the platform team (IN01 to IN07 in
the workbook), not a hardened landing-zone deployment: add VNet integration, private endpoints and
Key Vault references as your standards require.

## 1. Cosmos DB

```bash
RG=<resource-group>; LOC=<region>; COSMOS=<cosmos-account>
az cosmosdb create -g $RG -n $COSMOS --locations regionName=$LOC --capabilities EnableServerless
az cosmosdb sql database create -g $RG -a $COSMOS -n fnol
az cosmosdb sql container create -g $RG -a $COSMOS -d fnol -n extraction_documents -p /case_id
az cosmosdb sql container create -g $RG -a $COSMOS -d fnol -n app_config -p /id
az cosmosdb sql container create -g $RG -a $COSMOS -d fnol -n checkpoints -p /partition_key
az cosmosdb sql container create -g $RG -a $COSMOS -d fnol -n reconciled_claims -p /case_id
# audit events; --ttl -1 lets FNOL_AUDIT_TTL_DAYS expire old events (omit the setting to keep them)
az cosmosdb sql container create -g $RG -a $COSMOS -d fnol -n audit_events -p /case_id --ttl -1
az cosmosdb sql container create -g $RG -a $COSMOS -d fnol -n request_queue -p /transaction_id
```

Load the default business rules (and the sample emails, for a test environment) from your machine
after `az login` and giving yourself the data role below:

```bash
COSMOSDB_ENDPOINT=https://$COSMOS.documents.azure.com:443/ python tools/seed_cosmos.py --skip-create
```

The rules document (`app_config` / `fnol-business-rules`) has the shape `{"id", "version", "rules": {...}}`.
Keys in `rules` are the lower-case names in `config.BusinessRules`; unknown keys are rejected at start-up.
After editing it, call `POST /admin/config/reload` or restart the app.

## 2. Web app

```bash
PLAN=<plan>; APP=<web-app>
az appservice plan create -g $RG -n $PLAN --is-linux --sku P1v3
az webapp create -g $RG -p $PLAN -n $APP --runtime "PYTHON:3.11"
az webapp identity assign -g $RG -n $APP
az webapp config set -g $RG -n $APP --startup-file \
  "gunicorn -k uvicorn.workers.UvicornWorker -w 2 -b 0.0.0.0:8000 --timeout 300 fnol_agent.api:app"
az webapp config appsettings set -g $RG -n $APP --settings \
  SCM_DO_BUILD_DURING_DEPLOYMENT=true PRE_BUILD_COMMAND="pip install -U pip" \
  FNOL_INPUT_SOURCE=cosmos FNOL_CHECKPOINTER=cosmos FNOL_CONFIG_SOURCE=cosmos FNOL_CLAIM_STORE=cosmos \
  FNOL_AUDIT_SINK=cosmos FNOL_LOG_FORMAT=json FNOL_LOG_LEVEL=INFO \
  FNOL_REQUEST_QUEUE=cosmos FNOL_WORKER=on \
  FNOL_LLM=azure FNOL_INTEGRATIONS=placeholder \
  COSMOSDB_ENDPOINT=https://$COSMOS.documents.azure.com:443/ COSMOSDB_DATABASE=fnol \
  FOUNDRY_PROJECT_ENDPOINT=https://<resource>.services.ai.azure.com/api/projects/<project> \
  FNOL_REASONING_MODEL=<model-deployment-name> \
  APPLICATIONINSIGHTS_CONNECTION_STRING="<connection-string>"
```

`PRE_BUILD_COMMAND` upgrades pip: `langchain-azure-ai` depends on two pre-release Azure packages that
older pip versions fail to resolve.

## 3. Access for the managed identity

```bash
PRINCIPAL=$(az webapp identity show -g $RG -n $APP --query principalId -o tsv)

# Cosmos DB data plane (built-in "Cosmos DB Built-in Data Contributor")
az cosmosdb sql role assignment create -g $RG -a $COSMOS --scope "/" --principal-id $PRINCIPAL \
  --role-definition-id 00000000-0000-0000-0000-000000000002

# Foundry project: "Foundry User" (formerly "Azure AI User")
az role assignment create --assignee-object-id $PRINCIPAL --assignee-principal-type ServicePrincipal \
  --role "Foundry User" --scope <foundry-project-resource-id>   # "Azure AI User" before the rename
```

## 4. Deploy the code

From the `agentic` folder:

```bash
zip -r ../fnol_agent.zip . -x ".venv/*" "*.db" ".git/*" "__pycache__/*" ".env"
az webapp deploy -g $RG -n $APP --src-path ../fnol_agent.zip --type zip
curl https://$APP.azurewebsites.net/health
```

`/health` shows the active modes and where the business rules came from. A bad setting stops the app
at start-up with a message naming it (see the log stream).

## 5. Protect the API

Turn on App Service Authentication with Microsoft Entra ID and require authentication. Give the case
trigger (the ACU "case ready" process) and FNOL Express their own app registrations, and allow only
those to call `/cases/*` and `/fnol-express/callback`.

## What runs where

| Concern | Azure service | Code |
|---|---|---|
| Extraction JSONs | Cosmos DB `extraction_documents` | `azure_cosmos.CosmosInputSource` |
| Business rules | Cosmos DB `app_config` | `azure_cosmos.CosmosConfigStore`, `config.apply_overrides` |
| Reconciled JSON, every version + status | Cosmos DB `reconciled_claims` | `azure_cosmos.CosmosClaimStore`, `claim_store.py` |
| Paused workflows (CSR loop) | Cosmos DB `checkpoints` | `langchain_azure_cosmosdb.CosmosDBSaverSync` |
| Text analysis and reasoning | Azure OpenAI in Foundry | `llm.AzureOpenAIReasoner` (`langchain_azure_ai.chat_models.AzureAIOpenAIApiChatModel`) |
| Tracing | Application Insights | `langchain_azure_ai.callbacks.tracers.AzureAIOpenTelemetryTracer` |
| Policy, claims search, customer data, Kong/Guidewire, FNOL Express | not ready | `integrations/placeholders.py` |
