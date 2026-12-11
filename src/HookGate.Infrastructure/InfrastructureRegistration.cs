using HookGate.Core.Ingestion;
using HookGate.Infrastructure.Ingestion;
using HookGate.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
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
        services.AddSingleton<DeliveryPartitions>();

        return services;
    }
}
