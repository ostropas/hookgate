using System.Net;
using HookGate.Infrastructure.Persistence;
using HookGate.IntegrationTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace HookGate.IntegrationTests.Persistence;

public sealed class MigrationTests(PostgresFixture postgres)
{
    [Fact]
    public async Task Migrations_are_applied_at_startup_when_enabled()
    {
        var connectionString = await postgres.CreateEmptyDatabaseAsync(TestContext.Current.CancellationToken);
        await using var factory = new HookGateApiFactory(connectionString) { Settings = { ["Database:MigrateOnStartup"] = "true" } };
        using var client = factory.CreateClient();

        using var response = await client.GetAsync(new Uri("/health/ready", UriKind.Relative), TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal(
            ["deliveries", "deliveries_default", "delivery_keys", "outbox", "tenant_secrets"],
            await TablesAsync(connectionString));
    }

    [Fact]
    public async Task Startup_leaves_the_schema_alone_by_default()
    {
        var connectionString = await postgres.CreateEmptyDatabaseAsync(TestContext.Current.CancellationToken);
        await using var factory = new HookGateApiFactory(connectionString);
        using var client = factory.CreateClient();

        using var response = await client.GetAsync(new Uri("/health/ready", UriKind.Relative), TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Empty(await TablesAsync(connectionString));
    }

    [Fact]
    public async Task The_model_has_no_changes_that_a_migration_is_missing()
    {
        var options = new DbContextOptionsBuilder<HookGateDbContext>().UseNpgsql(postgres.DataSource).Options;
        await using var context = new HookGateDbContext(options);

        Assert.False(context.Database.HasPendingModelChanges());
        Assert.Empty(await context.Database.GetPendingMigrationsAsync(TestContext.Current.CancellationToken));
    }

    private static async Task<List<string>> TablesAsync(string connectionString)
    {
        await using var dataSource = NpgsqlDataSource.Create(connectionString);
        await using var command = dataSource.CreateCommand(
            """
            SELECT tablename::text FROM pg_tables
            WHERE schemaname = 'public' AND tablename NOT LIKE '\_\_%' AND tablename NOT LIKE 'deliveries\_y%'
            ORDER BY tablename
            """);
        await using var reader = await command.ExecuteReaderAsync(TestContext.Current.CancellationToken);

        var tables = new List<string>();
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
        {
            tables.Add(reader.GetString(0));
        }

        return tables;
    }
}
