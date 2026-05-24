using System.ComponentModel.DataAnnotations;

namespace ReferenceData.Functions;

/// <summary>
/// Strongly-typed configuration for the ingestion function.
/// Bound from IConfiguration section "Ingestion" with startup validation.
///
/// Azure environment variable convention (double underscore = nested section):
///   Ingestion__CosmosEndpoint, Ingestion__DatabaseName, etc.
///
/// Key Vault secrets are referenced by name, NOT stored as values here.
/// The Key Vault URI is provided via:
///   Ingestion__KeyVaultUri   →  https://<vault-name>.vault.azure.net/
/// Program.cs wires AddAzureKeyVault() to pull all secrets from that vault
/// into IConfiguration automatically. No code in this class changes.
/// </summary>
public sealed class IngestionOptions
{
    public const string SectionName = "Ingestion";

    // ------------------------------------------------------------------
    // Required — must be set in App Configuration or Key Vault
    // ------------------------------------------------------------------

    [Required]
    public string CosmosEndpoint { get; set; } = string.Empty;

    [Required]
    public string DatabaseName { get; set; } = string.Empty;

    /// <summary>
    /// Azure Key Vault URI. When set, Program.cs adds it as a configuration
    /// source so all Key Vault secrets flow into IConfiguration automatically.
    /// Required in production; optional for local dev (Azurite + local env vars).
    /// Example: https://myproject-kv.vault.azure.net/
    /// </summary>
    public string? KeyVaultUri { get; set; }

    /// <summary>
    /// User-assigned Managed Identity client ID.
    /// Leave empty to use the system-assigned identity (most common).
    /// Required when the Function App has a user-assigned MI configured.
    /// </summary>
    public string? ManagedIdentityClientId { get; set; }

    /// <summary>
    /// Storage account URI for the dead-letter queue, used with Managed Identity.
    /// Example: https://mystorageaccount.queue.core.windows.net
    /// Preferred over AzureWebJobsStorage connection string in production.
    /// If empty, falls back to AzureWebJobsStorage connection string (local dev only).
    /// </summary>
    public string? StorageQueueUri { get; set; }

    // ------------------------------------------------------------------
    // Optional with safe defaults
    // ------------------------------------------------------------------

    public string DeadLetterQueueName { get; set; } = "reference-data-deadletter";

    [Range(1, long.MaxValue)]
    public long MaxBlobBytes { get; set; } = 50L * 1024 * 1024; // 50 MB

    [Range(0, int.MaxValue)]
    public int MaxItemFailures { get; set; } = 0;

    /// <summary>
    /// JSON field name used as the Cosmos DB partition key.
    /// Must match the partition key path defined on the Cosmos container.
    /// </summary>
    public string PartitionKeyField { get; set; } = "type";

    /// <summary>
    /// Azure region name for Cosmos SDK routing. Match your Function App region.
    /// Example: "East US", "West Europe"
    /// </summary>
    public string CosmosApplicationRegion { get; set; } = "East US";

    /// <summary>
    /// Number of SDK-level retries on Cosmos 429 (throttle) responses.
    /// Tune based on your provisioned throughput and expected load.
    /// </summary>
    [Range(0, 20)]
    public int CosmosMaxRetryAttempts { get; set; } = 9;

    /// <summary>
    /// Maximum total wait time (seconds) for all Cosmos SDK-level retries combined.
    /// </summary>
    [Range(1, 300)]
    public int CosmosMaxRetryWaitSeconds { get; set; } = 30;
}
