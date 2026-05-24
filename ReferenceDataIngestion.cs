using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.IO;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Azure.Storage.Queues;
using Microsoft.Azure.Cosmos;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace ReferenceData.Functions;

/// <summary>
/// Blob-triggered Azure Function — ingests JSON reference data into Cosmos DB.
///
/// Trigger:  EventGrid blob event on path reference-data/{container}/{file}.json
/// Output:   Cosmos DB upsert per document; failed blobs → dead-letter queue
/// </summary>
public sealed class ReferenceDataIngestion
{
    private readonly ILogger<ReferenceDataIngestion> _logger;
    private readonly CosmosClient _cosmosClient;
    private readonly QueueClient _deadLetterQueue;
    private readonly IngestionOptions _options;

    // Container client cache — thread-safe, populated on first access per container name.
    private readonly ConcurrentDictionary<string, Container> _containerCache = new();

    public ReferenceDataIngestion(
        ILogger<ReferenceDataIngestion> logger,
        CosmosClient cosmosClient,
        QueueClient deadLetterQueue,
        IOptions<IngestionOptions> options)
    {
        _logger          = logger;
        _cosmosClient    = cosmosClient;
        _deadLetterQueue = deadLetterQueue;
        _options         = options.Value;
    }

    // =========================================================================
    // Trigger
    // =========================================================================
    [Function(nameof(ReferenceDataIngestion))]
    public async Task RunAsync(
        [BlobTrigger(
            "reference-data/{subFolder}/{name}",
            Connection = "AzureWebJobsStorage",
            Source     = BlobTriggerSource.EventGrid)]
        Stream blobStream,
        string subFolder,
        string name,
        FunctionContext context)
    {
        var cancellationToken = context.CancellationToken;

        var blobName   = $"reference-data/{subFolder}/{name}";
        var startTime  = DateTime.UtcNow;

        // P7: Stable correlation ID per blob invocation — ties all log entries
        // for a single blob together in Application Insights and Log Analytics.
        var correlationId = Guid.NewGuid().ToString("N")[..16];

        using var logScope = _logger.BeginScope(new Dictionary<string, object>
        {
            ["CorrelationId"] = correlationId,
            ["BlobName"]      = blobName
        });

        _logger.LogInformation(
            "Starting ingestion of {BlobName} [CorrelationId={CorrelationId}]",
            blobName, correlationId);

        var alreadyDeadLettered = false;

        try
        {
            // ------------------------------------------------------------------
            // Stage 1 — Blob size guard
            // ------------------------------------------------------------------
            if (blobStream.CanSeek && blobStream.Length > _options.MaxBlobBytes)
            {
                _logger.LogError(
                    "Blob {BlobName} rejected: size {BlobSize} bytes exceeds limit {MaxSize} bytes",
                    blobName, blobStream.Length, _options.MaxBlobBytes);

                await SendDeadLetterAsync(
                    blobName, correlationId,
                    $"Blob size {blobStream.Length:N0} bytes exceeds limit {_options.MaxBlobBytes:N0} bytes",
                    startTime, cancellationToken: cancellationToken);

                return; // Oversized blobs are never retried
            }

            // ------------------------------------------------------------------
            // Stage 2 — Read blob content
            // leaveOpen:true prevents StreamReader from disposing blobStream
            // before the Functions runtime finishes with it.
            // ------------------------------------------------------------------
            string content;
            using (var reader = new StreamReader(blobStream, Encoding.UTF8, leaveOpen: true))
            {
                content = await reader.ReadToEndAsync(cancellationToken);
            }

            // ------------------------------------------------------------------
            // Stage 3 — Parse JSON
            // ------------------------------------------------------------------
            JsonNode data;
            try
            {
                data = JsonNode.Parse(content)
                    ?? throw new InvalidOperationException("JSON document parsed to null.");
            }
            catch (JsonException ex)
            {
                throw new InvalidOperationException(
                    $"Invalid JSON in blob '{blobName}': {ex.Message}", ex);
            }

            // ------------------------------------------------------------------
            // Stage 4 — Infer target Cosmos container from blob path
            // ------------------------------------------------------------------
            var targetContainer = InferContainerFromPath(blobName)
                ?? throw new InvalidOperationException(
                    $"Cannot determine Cosmos container for '{blobName}'. " +
                    "Path must follow: reference-data/<container>/<file>.json");

            _logger.LogInformation(
                "Routing {BlobName} to Cosmos container {Container}",
                blobName, targetContainer);

            var container = _containerCache.GetOrAdd(
                targetContainer,
                key => _cosmosClient
                    .GetDatabase(_options.DatabaseName)
                    .GetContainer(key));

            // ------------------------------------------------------------------
            // Stage 5 — Normalise: single object → array
            // ------------------------------------------------------------------
            var items = data is JsonArray array
                ? array
                : new JsonArray(data.DeepClone());

            // ------------------------------------------------------------------
            // Stage 6 — Upsert loop
            // ------------------------------------------------------------------
            var upsertedCount = 0;
            var failedItems   = new List<FailedItem>();

            foreach (var rawNode in items)
            {
                cancellationToken.ThrowIfCancellationRequested();

                if (rawNode is not JsonObject item)
                {
                    _logger.LogWarning(
                        "Skipping non-object array element in {BlobName}", blobName);
                    continue;
                }

                // Deterministic ID — resolved before audit fields to keep hash stable
                if (!item.ContainsKey("id"))
                {
                    item["id"] = item["Id"]?.GetValue<string>()
                                 ?? item["code"]?.GetValue<string>()
                                 ?? DeterministicId(item);
                }

                // Audit fields — written after ID so they don't affect the hash
                item["_sourceBlob"]       = blobName;
                item["_ingestedAt"]       = DateTime.UtcNow.ToString("o");
                item["_ingestionVersion"] = "1.1";
                item["_correlationId"]    = correlationId; // P7: traceable back to this invocation

                var itemId    = item["id"]?.GetValue<string>() ?? "(unknown)";
                var pkValue   = item[_options.PartitionKeyField]?.GetValue<string>() ?? itemId;
                var partitionKey = new PartitionKey(pkValue);

                try
                {
                    await container.UpsertItemAsync(
                        item:              item,
                        partitionKey:      partitionKey,
                        cancellationToken: cancellationToken);

                    upsertedCount++;
                }
                catch (CosmosException cosmosEx) when ((int)cosmosEx.StatusCode == 429)
                {
                    _logger.LogWarning(
                        "Cosmos throttle (429) for item {ItemId} in {BlobName}: {Message}",
                        itemId, blobName, cosmosEx.Message);
                    failedItems.Add(new FailedItem(itemId, $"429 Throttled: {cosmosEx.Message}"));
                }
                catch (CosmosException cosmosEx)
                {
                    _logger.LogWarning(
                        "Cosmos error {StatusCode} for item {ItemId} in {BlobName}: {Message}",
                        (int)cosmosEx.StatusCode, itemId, blobName, cosmosEx.Message);
                    failedItems.Add(new FailedItem(itemId, $"{(int)cosmosEx.StatusCode}: {cosmosEx.Message}"));
                }
                catch (Exception itemEx)
                {
                    _logger.LogWarning(
                        "Unexpected error for item {ItemId} in {BlobName}: {Message}",
                        itemId, blobName, itemEx.Message);
                    failedItems.Add(new FailedItem(itemId, itemEx.Message));
                }
            }

            // ------------------------------------------------------------------
            // Stage 7 — Evaluate failure threshold
            // ------------------------------------------------------------------
            if (failedItems.Count > _options.MaxItemFailures)
            {
                alreadyDeadLettered = true;
                var failError =
                    $"{failedItems.Count} item(s) failed (threshold: {_options.MaxItemFailures})";

                await SendDeadLetterAsync(
                    blobName, correlationId, failError,
                    startTime, failedItems, cancellationToken);

                throw new InvalidOperationException(
                    $"{failedItems.Count}/{items.Count} items failed — blob dead-lettered.");
            }

            // ------------------------------------------------------------------
            // Stage 8 — Success telemetry
            // ------------------------------------------------------------------
            var durationMs = (long)(DateTime.UtcNow - startTime).TotalMilliseconds;

            using (_logger.BeginScope(new Dictionary<string, object>
            {
                ["event"]            = "reference_data_ingested",
                ["target_container"] = targetContainer,
                ["items_total"]      = items.Count,
                ["items_upserted"]   = upsertedCount,
                ["items_failed"]     = failedItems.Count,
                ["duration_ms"]      = durationMs
            }))
            {
                _logger.LogInformation(
                    "Ingestion complete: {Upserted}/{Total} items from {BlobName} in {DurationMs}ms",
                    upsertedCount, items.Count, blobName, durationMs);
            }
        }
        catch (OperationCanceledException)
        {
            _logger.LogWarning(
                "Ingestion of {BlobName} cancelled by host shutdown [CorrelationId={CorrelationId}]",
                blobName, correlationId);
            throw;
        }
        catch (Exception ex)
        {
            var durationMs = (long)(DateTime.UtcNow - startTime).TotalMilliseconds;

            _logger.LogError(ex,
                "Failed to process {BlobName} after {DurationMs}ms [CorrelationId={CorrelationId}]",
                blobName, durationMs, correlationId);

            if (!alreadyDeadLettered)
            {
                await SendDeadLetterAsync(
                    blobName, correlationId, ex.Message,
                    startTime, cancellationToken: cancellationToken);
            }

            using (_logger.BeginScope(new Dictionary<string, object>
            {
                ["event"]       = "reference_data_failed",
                ["duration_ms"] = durationMs,
                ["error"]       = ex.Message[..Math.Min(ex.Message.Length, 500)]
            }))
            {
                _logger.LogError("Blob dead-lettered: {BlobName}", blobName);
            }

            throw; // Preserve Azure Functions retry behaviour
        }
    }

    // =========================================================================
    // Helpers
    // =========================================================================

    /// <summary>
    /// Derives the Cosmos DB container name from the blob path.
    /// Convention: reference-data/{container}/{file}.json → returns {container}
    /// Returns null if the path has no sub-folder (blob is at root level).
    /// </summary>
    private static string? InferContainerFromPath(string blobName)
    {
        var parts = blobName.Replace('\\', '/').Split('/');
        return parts.Length >= 3 ? parts[1] : null;
    }

    /// <summary>
    /// Produces a stable 32-char hex document ID by sorting JSON keys before
    /// hashing with SHA-256. Sorting ensures that the same content with different
    /// property insertion order always produces the same ID.
    /// </summary>
    private static string DeterministicId(JsonObject item)
    {
        var sorted = new SortedDictionary<string, JsonNode?>(StringComparer.Ordinal);
        foreach (var kvp in item)
        {
            sorted[kvp.Key] = kvp.Value?.DeepClone();
        }

        var sortedNode = new JsonObject();
        foreach (var kvp in sorted)
        {
            sortedNode[kvp.Key] = kvp.Value;
        }

        var hashBytes = SHA256.HashData(
            Encoding.UTF8.GetBytes(sortedNode.ToJsonString()));

        return Convert.ToHexString(hashBytes)[..32].ToLowerInvariant();
    }

    /// <summary>
    /// Serialises a dead-letter payload and writes it to Azure Queue Storage.
    /// The QueueClient is a singleton created at startup (Program.cs) — this method
    /// does NOT call CreateIfNotExistsAsync (P6: that is done once at startup).
    /// Queue write failures are logged but never re-thrown to avoid masking the
    /// original processing error.
    /// </summary>
    private async Task SendDeadLetterAsync(
        string blobName,
        string correlationId,
        string error,
        DateTime startTime,
        IReadOnlyList<FailedItem>? failedItems = null,
        CancellationToken cancellationToken = default)
    {
        try
        {
            var payload = new DeadLetterPayload(
                BlobName:      blobName,
                CorrelationId: correlationId,
                Error:         error,
                Timestamp:     DateTime.UtcNow.ToString("o"),
                DurationMs:    (long)(DateTime.UtcNow - startTime).TotalMilliseconds,
                FailedItems:   failedItems ?? Array.Empty<FailedItem>()
            );

            await _deadLetterQueue.SendMessageAsync(
                JsonSerializer.Serialize(payload),
                cancellationToken: cancellationToken);

            _logger.LogInformation(
                "Dead-letter message queued for {BlobName} [CorrelationId={CorrelationId}]",
                blobName, correlationId);
        }
        catch (Exception qEx)
        {
            _logger.LogError(qEx,
                "Failed to write dead-letter message for {BlobName} [CorrelationId={CorrelationId}]",
                blobName, correlationId);
        }
    }

    // =========================================================================
    // Records
    // =========================================================================
    private record FailedItem(string Id, string Error);

    private record DeadLetterPayload(
        string BlobName,
        string CorrelationId,
        string Error,
        string Timestamp,
        long DurationMs,
        IReadOnlyList<FailedItem> FailedItems);
}
