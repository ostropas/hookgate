using Confluent.Kafka;
using HookGate.Core.Ingestion;
using HookGate.Core.Publishing;
using HookGate.Infrastructure.Ingestion;
using HookGate.Infrastructure.Messaging;
using HookGate.Infrastructure.Outbox;
using HookGate.Infrastructure.Persistence;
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
        services.AddSingleton<WebhookPartitions>();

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
}
