# Reference Data Ingestion

An Azure Function that automatically ingests JSON reference and lookup data from Azure Blob Storage into Azure Cosmos DB. Whenever a JSON file is dropped into the `reference-data` container, the function parses it, enriches each document with audit metadata, and upserts it into the correct Cosmos DB container — with dead-lettering, structured telemetry, and graceful error handling throughout.

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [How It Works](#how-it-works)
- [Project Structure](#project-structure)
- [Prerequisites](#prerequisites)
- [Configuration](#configuration)
- [Blob Naming Convention](#blob-naming-convention)
- [Document ID Resolution](#document-id-resolution)
- [Dead-Letter Queue](#dead-letter-queue)
- [Observability](#observability)
- [NuGet Dependencies](#nuget-dependencies)
- [Local Development](#local-development)
- [Deployment](#deployment)
- [Security](#security)
- [Known Limitations](#known-limitations)

---

## Architecture Overview

```
Azure Blob Storage
  └── reference-data/
        └── {container}/{file}.json
                │
                │  EventGrid blob event
                ▼
     ┌──────────────────────────┐
     │  ReferenceDataIngestion  │  Azure Function (Isolated Worker, .NET 8)
     │  ─────────────────────── │
     │  1. Size guard           │
     │  2. Parse JSON           │
     │  3. Infer container      │
     │  4. Validate schema      │
     │  5. Assign IDs           │
     │  6. Add audit fields     │
     │  7. Upsert to Cosmos DB  │
     │  8. Emit telemetry       │
     └──────────┬───────────────┘
                │                     ┌─────────────────────┐
                ├────── success ──────▶│   Azure Cosmos DB   │
                │                     └─────────────────────┘
                │                     ┌─────────────────────┐
                └────── failure ──────▶│ Dead-Letter Queue   │
                                      └─────────────────────┘
```

---

## How It Works

1. A JSON file is uploaded to the `reference-data/{container}/` path in Azure Blob Storage.
2. An EventGrid event fires the `ReferenceDataIngestion` function.
3. The function checks the blob size. Blobs exceeding the configured limit are rejected immediately and sent to the dead-letter queue — they are not retried.
4. The blob content is read and parsed as JSON. Both a single object `{}` and an array `[{}, {}]` at the root are supported.
5. The Cosmos DB target container is inferred from the blob path (see [Blob Naming Convention](#blob-naming-convention)).
6. Each document is assigned a stable, deterministic `id` if one is not already present (see [Document ID Resolution](#document-id-resolution)).
7. Audit metadata is appended to every document before upserting.
8. Each document is upserted into Cosmos DB individually. Per-item failures are collected; if the number of failures exceeds the configured threshold, the entire blob is dead-lettered and the function throws so the Azure Functions retry policy can attempt reprocessing.
9. On success, structured telemetry is emitted to Application Insights.

---

## Project Structure

```
ReferenceDataIngestion/
├── ReferenceDataIngestion.cs     # Function trigger and processing pipeline
├── IngestionOptions.cs           # Strongly-typed configuration model
├── Program.cs                    # Isolated Worker host setup and DI registration
├── ReferenceDataIngestion.csproj # Project and NuGet package definitions
├── host.json                     # Runtime settings: retry, timeout, logging
├── appsettings.json              # Configuration values (non-secret)
└── local.settings.json           # Local development environment variables (never commit)
```

---

## Prerequisites

| Requirement | Version |
|-------------|---------|
| .NET SDK | 8.0 or later |
| Azure Functions Core Tools | v4.x |
| Azure Storage Account | General Purpose v2 |
| Azure Cosmos DB account | Core (SQL) API |
| Azure CLI | Latest recommended |

The storage account must have **EventGrid system topic** enabled for blob events, or the trigger can be changed to polling mode by removing the `Source = BlobTriggerSource.EventGrid` attribute.

---

## Configuration

All settings use the `Ingestion__` prefix in environment variables (double underscore maps to nested JSON section). In `appsettings.json` they sit under the `"Ingestion"` section.

| Setting | Env Var | Required | Default | Description |
|---------|---------|:--------:|---------|-------------|
| Cosmos DB endpoint | `Ingestion__CosmosEndpoint` | ✅ | — | Full Cosmos account URI e.g. `https://myaccount.documents.azure.com:443/` |
| Database name | `Ingestion__DatabaseName` | ✅ | — | Target Cosmos database |
| Storage connection | `AzureWebJobsStorage` | ✅ | — | Storage account connection string for trigger and dead-letter queue |
| App Insights | `APPLICATIONINSIGHTS_CONNECTION_STRING` | ⚠️ Recommended | — | Required for telemetry to reach Application Insights |
| Dead-letter queue name | `Ingestion__DeadLetterQueueName` | ❌ | `reference-data-deadletter` | Queue name for failure messages |
| Max blob size | `Ingestion__MaxBlobBytes` | ❌ | `52428800` (50 MB) | Blobs larger than this value are dead-lettered without being read |
| Max item failures | `Ingestion__MaxItemFailures` | ❌ | `0` | Number of per-item upsert failures tolerated before the blob is dead-lettered. `0` means all items must succeed |
| Partition key field | `Ingestion__PartitionKeyField` | ❌ | `type` | JSON field name used as the Cosmos DB partition key |
| Cosmos region | `Ingestion__CosmosApplicationRegion` | ❌ | `East US` | Azure region for Cosmos SDK routing — set to your deployment region |

> **Production note:** Store secrets such as `AzureWebJobsStorage` and `APPLICATIONINSIGHTS_CONNECTION_STRING` as Azure Key Vault references in the Function App configuration, not as plain text.

---

## Blob Naming Convention

The target Cosmos DB container is derived from the blob path. The path must include a sub-folder whose name matches the destination container:

```
reference-data/{container}/{filename}.json
```

Examples:

| Blob path | Cosmos container |
|-----------|-----------------|
| `reference-data/countries/all.json` | `countries` |
| `reference-data/products/2026-05.json` | `products` |
| `reference-data/currencies/latest.json` | `currencies` |

Blobs placed directly at `reference-data/{filename}.json` (no sub-folder) cannot be routed and are dead-lettered.

---

## Document ID Resolution

Each document must have a Cosmos DB `id` field. The function resolves it in this order:

1. Use the existing `id` field if present.
2. Use the `Id` field (Pascal case) if present.
3. Use the `code` field if present.
4. Generate a **deterministic 32-character hex ID** by hashing the document's content (SHA-256, keys sorted alphabetically). This ensures that re-uploading the same file upserts existing documents rather than creating duplicates.

Audit fields (`_sourceBlob`, `_ingestedAt`, `_ingestionVersion`) are added **after** the ID is assigned so they do not influence the hash.

---

## Dead-Letter Queue

Failed blobs and blobs with too many item-level failures are written as JSON messages to the dead-letter queue (`reference-data-deadletter` by default).

### Message Schema

```json
{
  "BlobName":    "reference-data/products/may.json",
  "Error":       "3 item(s) failed to upsert (threshold: 0)",
  "Timestamp":   "2026-05-22T10:34:56.123Z",
  "DurationMs":  1482,
  "FailedItems": [
    { "Id": "prod-001", "Error": "429 Throttled: Request rate is large." },
    { "Id": "prod-007", "Error": "400: PartitionKey value must be supplied." }
  ]
}
```

`FailedItems` is an empty array for blob-level failures (invalid JSON, oversized blob, missing container).

Blobs that exceed the size limit are **not retried** — the function returns cleanly after dead-lettering them. All other failures re-throw, allowing the Azure Functions retry policy (exponential backoff, up to 3 retries) to attempt reprocessing before giving up.

---

## Observability

The function emits structured log records to Application Insights via `ILogger` scopes. The following custom dimensions are available in the `traces` table.

### Successful ingestion — `reference_data_ingested`

| Dimension | Type | Description |
|-----------|------|-------------|
| `event` | `string` | Always `reference_data_ingested` |
| `blob_name` | `string` | Source blob path |
| `target_container` | `string` | Destination Cosmos container |
| `items_total` | `int` | Total documents in the blob |
| `items_upserted` | `int` | Successfully upserted documents |
| `items_failed` | `int` | Documents that failed (below threshold) |
| `duration_ms` | `long` | End-to-end processing time in milliseconds |

### Failed ingestion — `reference_data_failed`

| Dimension | Type | Description |
|-----------|------|-------------|
| `event` | `string` | Always `reference_data_failed` |
| `blob_name` | `string` | Source blob path |
| `duration_ms` | `long` | Time elapsed before failure |
| `error` | `string` | Error message (truncated to 500 characters) |

### Sample KQL queries

**Recent ingestion summary:**
```kusto
traces
| where customDimensions["event"] == "reference_data_ingested"
| project
    timestamp,
    blob        = tostring(customDimensions["blob_name"]),
    container   = tostring(customDimensions["target_container"]),
    upserted    = toint(customDimensions["items_upserted"]),
    failed      = toint(customDimensions["items_failed"]),
    duration_ms = tolong(customDimensions["duration_ms"])
| order by timestamp desc
```

**Failed ingestions in the last 24 hours:**
```kusto
traces
| where customDimensions["event"] == "reference_data_failed"
| where timestamp > ago(24h)
| project timestamp, blob = tostring(customDimensions["blob_name"]),
          error = tostring(customDimensions["error"])
| order by timestamp desc
```

---

## NuGet Dependencies

| Package | Version | Purpose |
|---------|---------|---------|
| `Microsoft.Azure.Functions.Worker` | `1.22.0` | Isolated Worker host |
| `Microsoft.Azure.Functions.Worker.Sdk` | `1.17.2` | Build tooling |
| `Microsoft.Azure.Functions.Worker.Extensions.Storage.Blobs` | `6.3.0` | Blob trigger binding |
| `Microsoft.Azure.Functions.Worker.Extensions.Storage.Queues` | `5.5.0` | Queue storage binding |
| `Microsoft.Azure.Cosmos` | `3.38.1` | Cosmos DB SDK |
| `Azure.Identity` | `1.12.0` | Managed Identity / `DefaultAzureCredential` |
| `Azure.Storage.Queues` | `12.19.0` | Dead-letter queue client |
| `Microsoft.ApplicationInsights.WorkerService` | `2.22.0` | Application Insights telemetry |
| `Microsoft.Azure.Functions.Worker.ApplicationInsights` | `1.2.0` | App Insights isolated worker integration |
| `Microsoft.Extensions.Options.DataAnnotations` | `8.0.0` | Startup configuration validation |

> Version numbers reflect what was tested. Verify against NuGet for the latest stable releases before deploying.

---

## Local Development

### 1. Install prerequisites

```bash
dotnet tool install -g Microsoft.Azure.Functions.Core.Tools --version 4.*
```

### 2. Start local storage emulator

[Azurite](https://learn.microsoft.com/azure/storage/common/storage-use-azurite) is recommended:

```bash
npm install -g azurite
azurite --silent --location ./azurite-data
```

### 3. Configure local settings

Copy `local.settings.json` and fill in your values:

```json
{
  "IsEncrypted": false,
  "Values": {
    "AzureWebJobsStorage":                   "UseDevelopmentStorage=true",
    "FUNCTIONS_WORKER_RUNTIME":              "dotnet-isolated",
    "APPLICATIONINSIGHTS_CONNECTION_STRING": "<your-connection-string>",
    "Ingestion__CosmosEndpoint":             "https://<your-account>.documents.azure.com:443/",
    "Ingestion__DatabaseName":               "<your-database>",
    "Ingestion__DeadLetterQueueName":        "reference-data-deadletter",
    "Ingestion__MaxBlobBytes":               "52428800",
    "Ingestion__MaxItemFailures":            "0",
    "Ingestion__PartitionKeyField":          "type",
    "Ingestion__CosmosApplicationRegion":    "East US"
  }
}
```

> `local.settings.json` is excluded from publish and should never be committed to source control.

### 4. Run the function

```bash
dotnet build
func start
```

### 5. Test with a sample file

Upload a JSON file to the `reference-data/countries/` path in your local Azurite instance using [Azure Storage Explorer](https://azure.microsoft.com/products/storage/storage-explorer) or the Azure CLI:

```bash
az storage blob upload \
  --account-name devstoreaccount1 \
  --container-name reference-data \
  --name countries/sample.json \
  --file ./test-data/countries-sample.json \
  --connection-string "UseDevelopmentStorage=true"
```

---

## Deployment

### Deploy via Azure CLI

```bash
# Build and publish
dotnet publish -c Release -o ./publish

# Deploy to an existing Function App
func azure functionapp publish <your-function-app-name> --dotnet-isolated
```

### Required Azure resources

- **Function App** — .NET 8 Isolated, Functions runtime v4
- **Storage Account** — used for blob trigger, queue storage, and Function App internal storage
- **Cosmos DB account** — Core (SQL) API; containers must exist before deployment
- **Application Insights** — recommended for production monitoring
- **Managed Identity** — the Function App's system-assigned identity must have the following role assignments:

| Resource | Role |
|----------|------|
| Cosmos DB account | `Cosmos DB Built-in Data Contributor` |
| Storage Account (dead-letter queue) | `Storage Queue Data Contributor` |

### EventGrid subscription

The blob trigger uses EventGrid for low-latency event delivery. Create a system topic on the storage account:

```bash
az eventgrid system-topic create \
  --resource-group <rg> \
  --name <topic-name> \
  --location <location> \
  --topic-type microsoft.storage.storageaccounts \
  --source /subscriptions/<sub>/resourceGroups/<rg>/providers/Microsoft.Storage/storageAccounts/<account>
```

---

## Security

- **No secrets in code.** All credentials use `DefaultAzureCredential`, which resolves to the Function App's Managed Identity in Azure and your local Azure CLI session during development.
- **No connection strings in source control.** `local.settings.json` is excluded from `CopyToPublishDirectory` and should be in `.gitignore`.
- **Key Vault references** are recommended for `AzureWebJobsStorage` and `APPLICATIONINSIGHTS_CONNECTION_STRING` in production Function App configuration.
- **Blob content is not logged.** Only blob names, item IDs, and error messages are written to logs.

---

## Known Limitations

| Area | Current Behaviour | Recommended Extension |
|------|------------------|-----------------------|
| Large files | Rejected if > 50 MB (configurable) | Implement streaming JSON parsing with `Utf8JsonReader` for files exceeding the limit |
| Partition key | Configurable field name; falls back to `id` | Consider reading the partition key path from Cosmos DB container metadata for fully dynamic routing |
| Schema validation | Not implemented | Add `JsonSchema.Net` and place schema files at `schemas/<container>.schema.json` |
| Blob metadata routing | Path-only inference | Inject `BlobServiceClient` and read custom blob metadata tags for metadata-driven container routing |
| Dead-letter reprocessing | Messages sit in queue | Build a companion queue-triggered function to inspect and replay dead-lettered blobs after manual review |
| Multi-region Cosmos | Single region configured | Set `CosmosClientOptions.ApplicationPreferredRegions` for multi-region failover |
