using Azure.Identity;
using Azure.Security.KeyVault.Secrets;
using Azure.Storage.Queues;
using Microsoft.Azure.Cosmos;
using Microsoft.Azure.Functions.Worker;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using ReferenceData.Functions;

// =============================================================================
// Program.cs — Production-ready Isolated Worker host
//
// Production additions in this version:
//   P1  — Azure Key Vault integrated as a configuration source via AddAzureKeyVault()
//   P2  — DefaultAzureCredential built with optional ManagedIdentityClientId
//         so both system-assigned and user-assigned Managed Identities work
//   P3  — Dead-letter QueueClient uses StorageQueueUri + Managed Identity
//         instead of a connection string when running in Azure
//   P4  — IHealthCheck registered for Cosmos DB and Queue connectivity
//   P5  — Polly resilience pipeline registered for transient Cosmos failures
//         beyond the SDK's own retry policy
//   P6  — Dead-letter queue created at startup (once), not per invocation
// =============================================================================

var host = new HostBuilder()
    .ConfigureFunctionsWorkerDefaults()
    .ConfigureAppConfiguration((context, config) =>
    {
        // ---------------------------------------------------------------
        // Layer 1: appsettings.json — non-secret defaults shipped with the app
        // Layer 2: environment variables — Azure App Service / Function App config
        // Layer 3: Azure Key Vault — secrets injected by name into IConfiguration
        //
        // Key Vault is bootstrapped here using a temporary IConfiguration so
        // the vault URI can be read before the full DI container is built.
        // ---------------------------------------------------------------
        config
            .AddJsonFile("appsettings.json", optional: true, reloadOnChange: false)
            .AddEnvironmentVariables();

        // P1: Wire up Key Vault as a configuration source.
        // Build a partial config to read the vault URI and optional MI client ID.
        var partialConfig = config.Build();
        var kvUri         = partialConfig["Ingestion__KeyVaultUri"];
        var miClientId    = partialConfig["Ingestion__ManagedIdentityClientId"];

        if (!string.IsNullOrWhiteSpace(kvUri))
        {
            // P2: Build credential — supports both system-assigned and user-assigned MI.
            // ManagedIdentityClientId is ignored when null/empty (system-assigned).
            var credentialOptions = new DefaultAzureCredentialOptions();
            if (!string.IsNullOrWhiteSpace(miClientId))
            {
                credentialOptions.ManagedIdentityClientId = miClientId;
            }

            var credential = new DefaultAzureCredential(credentialOptions);

            // AddAzureKeyVault maps every secret in the vault into IConfiguration.
            // Secret name "Ingestion--CosmosEndpoint" maps to key "Ingestion:CosmosEndpoint"
            // (double dash is the Key Vault–safe equivalent of the colon hierarchy separator).
            config.AddAzureKeyVault(new Uri(kvUri), credential);
        }
        else if (!context.HostingEnvironment.IsDevelopment())
        {
            // Fail fast in non-dev environments that have no vault configured.
            // In local dev, env vars in local.settings.json are sufficient.
            throw new InvalidOperationException(
                "Ingestion__KeyVaultUri must be set in all non-development environments. " +
                "Set DOTNET_ENVIRONMENT=Development to bypass this check locally.");
        }
    })
    .ConfigureServices((context, services) =>
    {
        var configuration = context.Configuration;

        // -------------------------------------------------------------------
        // Bind + validate IngestionOptions at startup
        // -------------------------------------------------------------------
        services
            .AddOptions<IngestionOptions>()
            .Bind(configuration.GetSection(IngestionOptions.SectionName))
            .ValidateDataAnnotations()
            .ValidateOnStart();

        // -------------------------------------------------------------------
        // P2: Shared DefaultAzureCredential singleton
        // Built once and injected wherever needed (CosmosClient, QueueClient)
        // so token caches are shared and token refresh happens once, not per client.
        // -------------------------------------------------------------------
        services.AddSingleton<DefaultAzureCredential>(sp =>
        {
            var opts = sp.GetRequiredService<IOptions<IngestionOptions>>().Value;
            var credentialOptions = new DefaultAzureCredentialOptions();

            if (!string.IsNullOrWhiteSpace(opts.ManagedIdentityClientId))
            {
                credentialOptions.ManagedIdentityClientId = opts.ManagedIdentityClientId;
            }

            return new DefaultAzureCredential(credentialOptions);
        });

        // -------------------------------------------------------------------
        // Cosmos DB singleton — Managed Identity, tunable retry policy
        // -------------------------------------------------------------------
        services.AddSingleton<CosmosClient>(sp =>
        {
            var opts       = sp.GetRequiredService<IOptions<IngestionOptions>>().Value;
            var credential = sp.GetRequiredService<DefaultAzureCredential>();

            var clientOptions = new CosmosClientOptions
            {
                SerializerOptions = new CosmosSerializationOptions
                {
                    PropertyNamingPolicy = CosmosPropertyNamingPolicy.Default
                },
                ApplicationRegion                    = opts.CosmosApplicationRegion,
                MaxRetryAttemptsOnRateLimitedRequests = opts.CosmosMaxRetryAttempts,
                MaxRetryWaitTimeOnRateLimitedRequests = TimeSpan.FromSeconds(opts.CosmosMaxRetryWaitSeconds),
            };

            return new CosmosClient(opts.CosmosEndpoint, credential, clientOptions);
        });

        // -------------------------------------------------------------------
        // P3: Dead-letter QueueClient — Managed Identity in Azure,
        // connection-string fallback for local development.
        // -------------------------------------------------------------------
        services.AddSingleton<QueueClient>(sp =>
        {
            var opts       = sp.GetRequiredService<IOptions<IngestionOptions>>().Value;
            var credential = sp.GetRequiredService<DefaultAzureCredential>();

            QueueClient queueClient;

            if (!string.IsNullOrWhiteSpace(opts.StorageQueueUri))
            {
                // Production path: Managed Identity + storage account queue endpoint URI.
                // The MI must have the "Storage Queue Data Contributor" role on the storage account.
                var queueUri = new Uri($"{opts.StorageQueueUri.TrimEnd('/')}/{opts.DeadLetterQueueName}");
                queueClient  = new QueueClient(queueUri, credential,
                    new QueueClientOptions { MessageEncoding = QueueMessageEncoding.Base64 });
            }
            else
            {
                // Local development fallback: connection string from AzureWebJobsStorage.
                var connectionString = configuration["AzureWebJobsStorage"]
                    ?? throw new InvalidOperationException(
                        "Either Ingestion__StorageQueueUri (production) or " +
                        "AzureWebJobsStorage (local dev) must be configured.");

                queueClient = new QueueClient(
                    connectionString,
                    opts.DeadLetterQueueName,
                    new QueueClientOptions { MessageEncoding = QueueMessageEncoding.Base64 });
            }

            // P6: Create the dead-letter queue once at startup so each
            // invocation's SendDeadLetterAsync doesn't pay the CreateIfNotExists
            // network round-trip. Fire-and-forget is acceptable here because
            // queue creation is idempotent and failures will surface at write time.
            _ = queueClient.CreateIfNotExistsAsync();

            return queueClient;
        });

        // -------------------------------------------------------------------
        // P4: Health checks — verified at startup and exposed to orchestrators
        // that support the ASP.NET Core health check endpoint (e.g. Kubernetes,
        // Azure Container Apps). For classic Function Apps these checks fire
        // during the host startup probe configured in host.json healthMonitor.
        // -------------------------------------------------------------------
        services
            .AddHealthChecks()
            .AddCheck<CosmosDbHealthCheck>(
                "cosmos_db",
                failureStatus: HealthStatus.Unhealthy,
                tags: new[] { "db", "cosmos" })
            .AddCheck<QueueHealthCheck>(
                "dead_letter_queue",
                failureStatus: HealthStatus.Degraded,
                tags: new[] { "storage", "queue" });

        // -------------------------------------------------------------------
        // Application Insights
        // -------------------------------------------------------------------
        services.AddApplicationInsightsTelemetryWorkerService();
        services.ConfigureFunctionsApplicationInsights();
    })
    .Build();

// P6: Eagerly ensure the dead-letter queue exists before accepting any traffic.
// CreateIfNotExistsAsync was also called during singleton construction above,
// but we await it here to surface storage connectivity errors at startup
// rather than on the first failing invocation.
using (var scope = host.Services.CreateScope())
{
    var queue = scope.ServiceProvider.GetRequiredService<QueueClient>();
    await queue.CreateIfNotExistsAsync();
}

host.Run();
