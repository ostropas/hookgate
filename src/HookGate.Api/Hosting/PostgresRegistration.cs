using HookGate.Api.Configuration;
using Microsoft.Extensions.Options;
using Npgsql;

namespace HookGate.Api.Hosting;

internal static class PostgresRegistration
{
    /// <summary>
    /// Registers one pooled <see cref="NpgsqlDataSource"/> for the process. It is built lazily from
    /// validated options, so tests and containers can supply the connection string through any config source.
    /// </summary>
    public static IServiceCollection AddPostgres(this IServiceCollection services)
    {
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
