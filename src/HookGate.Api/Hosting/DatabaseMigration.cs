using HookGate.Api.Configuration;
using HookGate.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;

namespace HookGate.Api.Hosting;

internal static class DatabaseMigration
{
    public static async Task MigrateDatabaseIfEnabledAsync(this WebApplication app)
    {
        if (!app.Services.GetRequiredService<IOptions<DatabaseOptions>>().Value.MigrateOnStartup)
        {
            return;
        }

        var contextFactory = app.Services.GetRequiredService<IDbContextFactory<HookGateDbContext>>();
        await using var context = await contextFactory.CreateDbContextAsync();
        await context.Database.MigrateAsync();
        app.Logger.DatabaseMigrated();
    }
}
