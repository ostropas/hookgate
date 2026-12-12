using System.Net;
using HookGate.Infrastructure.Persistence;
using HookGate.IntegrationTests.Infrastructure;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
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
            [
                "deliveries", "deliveries_default", "delivery_attempts", "delivery_attempts_default", "outbox",
                "subscription_secrets", "subscriptions", "tenant_secrets", "webhook_keys", "webhooks", "webhooks_default",
            ],
            await TablesAsync(connectionString));
    }

    [Fact]
    public async Task Upgrading_renames_partitions_created_under_the_old_names_and_keeps_their_rows()
    {
        var connectionString = await postgres.CreateEmptyDatabaseAsync(TestContext.Current.CancellationToken);
        await using var dataSource = NpgsqlDataSource.Create(connectionString);
        var options = new DbContextOptionsBuilder<HookGateDbContext>().UseNpgsql(dataSource).Options;
        await using var context = new HookGateDbContext(options);
        var migrator = context.GetService<IMigrator>();
        await migrator.MigrateAsync("20261211091743_IngestionSchema", TestContext.Current.CancellationToken);

        // What stage 2's partition service left behind: a monthly partition attached to the old table, with a row in it.
        await using (var oldSchema = dataSource.CreateCommand(
            """
            CREATE TABLE deliveries_y2030m01 (LIKE deliveries INCLUDING DEFAULTS INCLUDING CONSTRAINTS);
            ALTER TABLE deliveries ATTACH PARTITION deliveries_y2030m01 FOR VALUES FROM ('2030-01-01 00:00:00+00') TO ('2030-02-01 00:00:00+00');
            INSERT INTO deliveries (id, received_at, tenant_id, provider, delivery_id, body)
            VALUES ('01a26a2c-af9a-72fc-a117-52931e6c60a6', '2030-01-15 00:00:00+00', 'acme', 'github', 'd-1', '{}');
            INSERT INTO delivery_keys (tenant_id, provider, delivery_id, received_at) VALUES ('acme', 'github', 'd-1', '2030-01-15 00:00:00+00');
            """))
        {
            await oldSchema.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        await migrator.MigrateAsync(cancellationToken: TestContext.Current.CancellationToken);

        Assert.Equal(1L, await ScalarAsync(dataSource, "SELECT count(*) FROM webhooks_y2030m01"));
        Assert.Equal(1L, await ScalarAsync(dataSource, "SELECT count(*) FROM webhook_keys"));
        Assert.Equal(
            0L,
            await ScalarAsync(
                dataSource,
                "SELECT count(*) FROM pg_class WHERE relnamespace = 'public'::regnamespace AND (relname LIKE 'deliveries_y%' OR relname LIKE 'delivery_keys%')"));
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

    private static async Task<long> ScalarAsync(NpgsqlDataSource dataSource, string sql)
    {
        await using var command = dataSource.CreateCommand(sql);
        return (long)(await command.ExecuteScalarAsync(TestContext.Current.CancellationToken))!;
    }

    private static async Task<List<string>> TablesAsync(string connectionString)
    {
        await using var dataSource = NpgsqlDataSource.Create(connectionString);
        await using var command = dataSource.CreateCommand(
            """
            SELECT tablename::text FROM pg_tables
            WHERE schemaname = 'public' AND tablename NOT LIKE '\_\_%' AND tablename NOT LIKE 'webhooks\_y%'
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
