using System.Text;
using HookGate.Core.Ingestion;
using HookGate.Infrastructure.Ingestion;
using HookGate.Infrastructure.Persistence;
using HookGate.Infrastructure.Retention;
using HookGate.IntegrationTests.Infrastructure;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using Npgsql;

namespace HookGate.IntegrationTests.Persistence;

public sealed class RetentionTests(PostgresFixture postgres) : IAsyncLifetime
{
    private static readonly DateTimeOffset Now = new(2026, 12, 12, 9, 0, 0, TimeSpan.Zero);

    private NpgsqlDataSource _database = null!;

    public async ValueTask InitializeAsync() =>
        _database = NpgsqlDataSource.Create(await postgres.CreateMigratedDatabaseAsync(TestContext.Current.CancellationToken));

    public ValueTask DisposeAsync() => _database.DisposeAsync();

    [Fact]
    public async Task Whole_months_past_the_retention_are_dropped_and_old_keys_and_outbox_rows_are_deleted()
    {
        var partitions = new MonthlyPartitions(_database);
        foreach (var table in PartitionedTable.All)
        {
            await partitions.EnsureAsync(table, new DateTimeOffset(2026, 8, 15, 0, 0, 0, TimeSpan.Zero), monthsAhead: 1, TestContext.Current.CancellationToken);
        }

        // With 90 days the cutoff is 13 September: August is dropped whole, September stays.
        var august = await StoreAsync(new DateTimeOffset(2026, 8, 20, 0, 0, 0, TimeSpan.Zero));
        var september = await StoreAsync(new DateTimeOffset(2026, 9, 20, 0, 0, 0, TimeSpan.Zero));
        var earlySeptember = await StoreAsync(new DateTimeOffset(2026, 9, 10, 0, 0, 0, TimeSpan.Zero));
        var july = await StoreAsync(new DateTimeOffset(2026, 7, 10, 0, 0, 0, TimeSpan.Zero));
        var december = await StoreAsync(new DateTimeOffset(2026, 12, 10, 0, 0, 0, TimeSpan.Zero));
        await PublishAsync(september, Now.AddHours(-1));
        await PublishAsync(december, Now.AddDays(-2));

        var pass = await Job().RunAsync(TestContext.Current.CancellationToken);

        Assert.True(pass.Ran);
        Assert.Equal(["deliveries_y2026m08", "delivery_attempts_y2026m08", "webhooks_y2026m08"], pass.DroppedPartitions.Order(StringComparer.Ordinal));
        Assert.Equal(
            ["deliveries_y2026m09", "delivery_attempts_y2026m09", "webhooks_y2026m09"],
            await StringsAsync("SELECT relname FROM pg_class WHERE relname ~ '_y2026m\\d\\d$' ORDER BY relname COLLATE \"C\""));
        Assert.Equal([earlySeptember, september, december], await GuidsAsync("SELECT id FROM webhooks ORDER BY received_at"));
        Assert.Equal([december.ToString()], await StringsAsync("SELECT delivery_id FROM webhook_keys"));

        // Past the cutoff but in a month that is kept: the row stays as long as its webhook does.
        Assert.Equal([earlySeptember, september], await GuidsAsync("SELECT event_id FROM outbox ORDER BY event_received_at"));
        Assert.DoesNotContain(july, await GuidsAsync("SELECT id FROM webhooks_default"));
        Assert.DoesNotContain(august, await GuidsAsync("SELECT id FROM webhooks"));
    }

    [Fact]
    public async Task Only_one_worker_runs_the_retention_at_a_time()
    {
        await using var other = await _database.OpenConnectionAsync(TestContext.Current.CancellationToken);
        await using (var takeLock = new NpgsqlCommand("SELECT pg_advisory_lock(hashtext('hookgate.retention'))", other))
        {
            await takeLock.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        var stored = await StoreAsync(Now.AddDays(-200));

        Assert.False((await Job().RunAsync(TestContext.Current.CancellationToken)).Ran);
        Assert.Equal([stored], await GuidsAsync("SELECT id FROM webhooks"));
    }

    private RetentionJob Job() => new(
        _database,
        new MonthlyPartitions(_database),
        Options.Create(new RetentionOptions { BatchSize = 100 }),
        new FakeTimeProvider(Now));

    // The delivery id is the event id, so a test can find the key of each webhook.
    private async Task<Guid> StoreAsync(DateTimeOffset receivedAt)
    {
        var id = Guid.CreateVersion7();
        var webhook = new IncomingWebhook(id, "acme", "github", id.ToString(), receivedAt, Encoding.UTF8.GetBytes("{}"));
        Assert.Equal(StoreOutcome.Stored, await new PostgresWebhookStore(_database).StoreAsync(webhook, TestContext.Current.CancellationToken));
        return id;
    }

    private async Task PublishAsync(Guid eventId, DateTimeOffset publishedAt)
    {
        await using var publish = _database.CreateCommand("UPDATE outbox SET published_at = $2 WHERE event_id = $1");
        publish.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = eventId });
        publish.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = publishedAt });
        await publish.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    private async Task<List<Guid>> GuidsAsync(string sql)
    {
        await using var command = _database.CreateCommand(sql);
        await using var reader = await command.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        var values = new List<Guid>();
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
        {
            values.Add(reader.GetGuid(0));
        }

        return values;
    }

    private async Task<List<string>> StringsAsync(string sql)
    {
        await using var command = _database.CreateCommand(sql);
        await using var reader = await command.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        var values = new List<string>();
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
        {
            values.Add(reader.GetString(0));
        }

        return values;
    }
}
