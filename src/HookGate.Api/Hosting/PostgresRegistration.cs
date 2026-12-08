using HookGate.Api.Configuration;
using Microsoft.Extensions.Options;
using Npgsql;

namespace HookGate.Api.Hosting;

internal static class PostgresRegistration
{
    public static IServiceCollection AddPostgres(this IServiceCollection services)
    {
        // Built from options at resolve time, not from IConfiguration at startup, so test overrides apply.
        services.AddSingleton(sp =>
        {
            var options = sp.GetRequiredService<IOptions<DatabaseOptions>>().Value;
            var builder = new NpgsqlDataSourceBuilder(options.ConnectionString);
            builder.UseLoggerFactory(sp.GetRequiredService<ILoggerFactory>());
            return builder.Build();
        });

        return services;
    }
}
