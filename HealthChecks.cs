using Microsoft.Azure.Cosmos;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Azure.Storage.Queues;
using System.Threading;
using System.Threading.Tasks;

namespace ReferenceData.Functions;

// =============================================================================
// P4: Health checks — verifies live connectivity to Cosmos DB and Queue Storage.
//
// CosmosDbHealthCheck  — reads database properties; fails if unreachable/no access
// QueueHealthCheck     — checks queue existence;    degrades if unreachable
//
// These run during the host startup probe (healthMonitor in host.json) and
// are available via the /api/health HTTP endpoint if you add a Health HTTP trigger.
// =============================================================================

/// <summary>
/// Verifies that the Cosmos DB database is reachable and the identity has read access.
/// </summary>
public sealed class CosmosDbHealthCheck : IHealthCheck
{
    private readonly CosmosClient _cosmosClient;
    private readonly IngestionOptions _options;
    private readonly ILogger<CosmosDbHealthCheck> _logger;

    public CosmosDbHealthCheck(
        CosmosClient cosmosClient,
        IOptions<IngestionOptions> options,
        ILogger<CosmosDbHealthCheck> logger)
    {
        _cosmosClient = cosmosClient;
        _options      = options.Value;
        _logger       = logger;
    }

    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        try
        {
            var database = _cosmosClient.GetDatabase(_options.DatabaseName);
            await database.ReadAsync(cancellationToken: cancellationToken);
            return HealthCheckResult.Healthy("Cosmos DB is reachable.");
        }
        catch (CosmosException ex)
        {
            _logger.LogWarning(ex, "Cosmos DB health check failed with status {StatusCode}",
                (int)ex.StatusCode);
            return HealthCheckResult.Unhealthy(
                $"Cosmos DB returned HTTP {(int)ex.StatusCode}", ex);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Cosmos DB health check threw an unexpected exception");
            return HealthCheckResult.Unhealthy("Cosmos DB health check failed", ex);
        }
    }
}

/// <summary>
/// Verifies that the dead-letter queue storage account is reachable.
/// Reported as Degraded (not Unhealthy) because the main ingestion path
/// can still succeed even if the dead-letter queue is temporarily unavailable.
/// </summary>
public sealed class QueueHealthCheck : IHealthCheck
{
    private readonly QueueClient _queueClient;
    private readonly ILogger<QueueHealthCheck> _logger;

    public QueueHealthCheck(
        QueueClient queueClient,
        ILogger<QueueHealthCheck> logger)
    {
        _queueClient = queueClient;
        _logger      = logger;
    }

    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        try
        {
            // GetPropertiesAsync is a lightweight read that verifies
            // both connectivity and that the queue exists with correct permissions.
            await _queueClient.GetPropertiesAsync(cancellationToken);
            return HealthCheckResult.Healthy("Dead-letter queue is reachable.");
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Dead-letter queue health check failed");
            return HealthCheckResult.Degraded("Dead-letter queue health check failed", ex);
        }
    }
}
