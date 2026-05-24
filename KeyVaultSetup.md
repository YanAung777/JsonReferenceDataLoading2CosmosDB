# Azure Key Vault Setup Guide

Step-by-step instructions to wire Key Vault into the Reference Data Ingestion function.

---

## 1. Create the Key Vault

```bash
az keyvault create \
  --name <vault-name> \
  --resource-group <rg> \
  --location <location> \
  --enable-rbac-authorization true
```

`--enable-rbac-authorization true` uses Azure RBAC for access control (recommended over access policies).

---

## 2. Grant the Function App's Managed Identity access

```bash
# Get the Function App's principal ID
PRINCIPAL_ID=$(az functionapp identity show \
  --name <function-app-name> \
  --resource-group <rg> \
  --query principalId -o tsv)

# Get the Key Vault resource ID
KV_ID=$(az keyvault show \
  --name <vault-name> \
  --resource-group <rg> \
  --query id -o tsv)

# Grant Key Vault Secrets User role (read-only)
az role assignment create \
  --assignee $PRINCIPAL_ID \
  --role "Key Vault Secrets User" \
  --scope $KV_ID
```

---

## 3. Store secrets in Key Vault

Key Vault secret names use `--` (double dash) instead of `__` (double underscore)
because underscores are not allowed in Key Vault secret names. The Azure Key Vault
configuration provider automatically maps `--` back to `:` (the .NET config hierarchy
separator), which IConfiguration then resolves as nested section keys.

| App Setting | Key Vault Secret Name |
|-------------|----------------------|
| `Ingestion:CosmosEndpoint` | `Ingestion--CosmosEndpoint` |
| `Ingestion:DatabaseName` | `Ingestion--DatabaseName` |
| `Ingestion:StorageQueueUri` | `Ingestion--StorageQueueUri` |
| `APPLICATIONINSIGHTS_CONNECTION_STRING` | `ApplicationInsights--ConnectionString` |

```bash
az keyvault secret set \
  --vault-name <vault-name> \
  --name "Ingestion--CosmosEndpoint" \
  --value "https://<account>.documents.azure.com:443/"

az keyvault secret set \
  --vault-name <vault-name> \
  --name "Ingestion--DatabaseName" \
  --value "<your-database>"

az keyvault secret set \
  --vault-name <vault-name> \
  --name "Ingestion--StorageQueueUri" \
  --value "https://<storageaccount>.queue.core.windows.net"

az keyvault secret set \
  --vault-name <vault-name> \
  --name "ApplicationInsights--ConnectionString" \
  --value "<your-connection-string>"
```

---

## 4. Set the Key Vault URI in Function App configuration

Only the vault URI itself needs to be in Function App settings — everything else
is pulled from the vault automatically at startup.

```bash
az functionapp config appsettings set \
  --name <function-app-name> \
  --resource-group <rg> \
  --settings "Ingestion__KeyVaultUri=https://<vault-name>.vault.azure.net/"
```

---

## 5. Required Managed Identity role assignments (all resources)

| Resource | Role | Purpose |
|----------|------|---------|
| Key Vault | `Key Vault Secrets User` | Read secrets at startup |
| Cosmos DB account | `Cosmos DB Built-in Data Contributor` | Upsert documents |
| Storage Account | `Storage Queue Data Contributor` | Write to dead-letter queue |
| Storage Account | `Storage Blob Data Reader` | Read blobs (trigger) |

---

## 6. Verify secrets are being loaded

After deploying, check Application Insights for a startup log entry.
If Key Vault is unreachable the host will throw at startup:

```
System.InvalidOperationException: Failed to load configuration from Key Vault.
```

You can also verify locally by logging in with the Azure CLI and setting
`Ingestion__KeyVaultUri` in `local.settings.json`.

---

## Notes

- Secrets are loaded **once at cold-start**, not on every invocation. Restart
  the Function App after rotating a secret to pick up the new value.
- For zero-downtime secret rotation, consider enabling Key Vault secret versioning
  and using Azure App Configuration with Key Vault references — App Configuration
  supports dynamic refresh without restarts.
- Never store the Key Vault URI itself as a Key Vault secret — it must be available
  before the vault connection is established.
