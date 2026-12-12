using System.Diagnostics;
using System.Net;
using Confluent.Kafka;
using HookGate.Infrastructure.Delivery;
using Microsoft.Extensions.Http.Resilience;
using HookGate.Core.Ingestion;
using HookGate.Core.Publishing;
using HookGate.Infrastructure.FanOut;
using HookGate.Infrastructure.Ingestion;
using HookGate.Infrastructure.Messaging;
using HookGate.Infrastructure.Outbox;
using HookGate.Infrastructure.Persistence;
using HookGate.Infrastructure.Retention;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace HookGate.Infrastructure;

public static class InfrastructureRegistration
{
    public static IServiceCollection AddHookGateInfrastructure(this IServiceCollection services)
    {
        services.AddPooledDbContextFactory<HookGateDbContext>((provider, options) =>
            options.UseNpgsql(provider.GetRequiredService<NpgsqlDataSource>()));

        services.AddSingleton<ITenantSecretStore, PostgresTenantSecretStore>();
        services.AddSingleton<IWebhookStore, PostgresWebhookStore>();
        services.AddSingleton<MonthlyPartitions>();

        return services;
    }

    public static IServiceCollection AddOutboxPublishing(this IServiceCollection services)
    {
        services.AddSingleton(sp =>
        {
            var logger = sp.GetRequiredService<ILogger<KafkaTopic>>();
            return new AdminClientBuilder(KafkaClients.Admin(sp.GetRequiredService<IOptions<KafkaOptions>>().Value))
                .SetLogHandler((_, message) => KafkaClients.LogTo(logger, message))
                .SetErrorHandler((_, error) => KafkaClients.LogTo(logger, error))
                .Build();
        });
        services.AddSingleton<KafkaProducerState>();
        services.AddSingleton<KafkaTopic>();
        services.AddSingleton<IWebhookEventProducer, KafkaWebhookProducer>();
        services.AddSingleton<OutboxPublisher>();

        return services;
    }

    public static IServiceCollection AddDelivery(this IServiceCollection services)
    {
        services.AddHttpClient(SubscriberClient.Name)
            .ConfigurePrimaryHttpMessageHandler(sp =>
            {
                var options = sp.GetRequiredService<IOptions<DeliveryOptions>>().Value;
                return new SocketsHttpHandler
                {
                    ConnectCallback = new SubscriberConnector(options.AllowPrivateNetworks).ConnectAsync,
                    // Polly's per-try timeout ends the request first; this bounds the connection attempt, which
                    // runs on in the pool after the request that started it has given up.
                    ConnectTimeout = options.AttemptTimeout + TimeSpan.FromSeconds(5),
                    AllowAutoRedirect = false,
                    UseProxy = false,
                    AutomaticDecompression = DecompressionMethods.None,
                    PooledConnectionLifetime = TimeSpan.FromMinutes(5),
                    MaxResponseDrainSize = 0,

                    // Subscribers are outside the system: they get no trace ids of ours.
                    ActivityHeadersPropagator = DistributedContextPropagator.CreateNoOutputPropagator(),
                };
            })
            .ConfigureHttpClient(client => client.Timeout = Timeout.InfiniteTimeSpan)
            .AddStandardResilienceHandler()
            .Configure((resilience, sp) =>
            {
                var options = sp.GetRequiredService<IOptions<DeliveryOptions>>().Value;
                resilience.AttemptTimeout.Timeout = options.AttemptTimeout;
                resilience.TotalRequestTimeout.Timeout = options.RequestTimeout;
                // Polly needs at least one retry configured; with InnerRetries at 0 the predicate never asks for it.
                resilience.Retry.MaxRetryAttempts = Math.Max(1, options.InnerRetries);
                resilience.Retry.ShouldHandle = args => ValueTask.FromResult(
                    options.InnerRetries > 0 && !SubscriberClient.IsRefused(args.Outcome.Exception) && HttpClientResiliencePredicates.IsTransient(args.Outcome));
                resilience.CircuitBreaker.SamplingDuration = TimeSpan.FromTicks(Math.Max(TimeSpan.FromSeconds(30).Ticks, options.AttemptTimeout.Ticks * 2));
                resilience.CircuitBreaker.ShouldHandle = args => ValueTask.FromResult(
                    !SubscriberClient.IsRefused(args.Outcome.Exception) && HttpClientResiliencePredicates.IsTransient(args.Outcome));
            })
            .SelectPipelineByAuthority();

        services.AddSingleton<SubscriberClient>();
        services.AddSingleton(sp => new DeliveryExecutor(
            sp.GetRequiredService<NpgsqlDataSource>(),
            sp.GetRequiredService<SubscriberClient>(),
            sp.GetRequiredService<IOptions<DeliveryOptions>>(),
            sp.GetRequiredService<TimeProvider>(),
            sp.GetRequiredService<ILogger<DeliveryExecutor>>()));

        return services;
    }

    public static IServiceCollection AddRetention(this IServiceCollection services)
    {
        services.AddSingleton<RetentionJob>();

        return services;
    }

    public static IServiceCollection AddFanOut(this IServiceCollection services)
    {
        services.AddSingleton<IDeliveryFanOut, PostgresDeliveryFanOut>();
        services.AddSingleton<FanOutConsumer>();

        return services;
    }
}
