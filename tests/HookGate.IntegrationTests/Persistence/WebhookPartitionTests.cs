using System.Text;
using HookGate.Core.Ingestion;
using HookGate.Infrastructure.Ingestion;
using HookGate.Infrastructure.Persistence;
using HookGate.IntegrationTests.Infrastructure;
using Microsoft.Extensions.Time.Testing;
using Npgsql;

namespace HookGate.IntegrationTests.Persistence;

public sealed class WebhookPartitionTests(PostgresFixture postgres)
{
    // Each test owns months that nothing else in the assembly writes to.
    [Fact]
    public async Task A_row_waiting_in_the_default_partition_moves_when_its_month_is_created()
    {
        var receivedAt = new DateTimeOffset(2031, 3, 15, 12, 0, 0, TimeSpan.Zero);
        var webhook = new IncomingWebhook(Guid.CreateVersion7(receivedAt), "partition-test", "github", Guid.NewGuid().ToString(), receivedAt, "{}"u8.ToArray());
        var partitions = new MonthlyPartitions(postgres.DataSource);

        Assert.Equal(StoreOutcome.Stored, await new PostgresWebhookStore(postgres.DataSource).StoreAsync(webhook, TestContext.Current.CancellationToken));
        Assert.Equal("webhooks_default", await PartitionOfAsync(webhook.EventId));

        var created = await partitions.EnsureAsync(PartitionedTable.Webhooks, receivedAt, monthsAhead: 0, TestContext.Current.CancellationToken);

        Assert.Equal(["webhooks_y2031m03"], created);
        Assert.Equal("webhooks_y2031m03", await PartitionOfAsync(webhook.EventId));
        Assert.Empty(await partitions.EnsureAsync(PartitionedTable.Webhooks, receivedAt, monthsAhead: 0, TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Months_ahead_are_created_across_a_year_boundary_and_take_rows_from_their_first_instant()
    {
        var now = new DateTimeOffset(2032, 12, 20, 0, 0, 0, TimeSpan.Zero);
        var firstInstantOfJanuary = new DateTimeOffset(2033, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var webhook = new IncomingWebhook(Guid.CreateVersion7(firstInstantOfJanuary), "partition-test", "github", Guid.NewGuid().ToString(), firstInstantOfJanuary, "{}"u8.ToArray());

        var created = await new MonthlyPartitions(postgres.DataSource).EnsureAsync(PartitionedTable.Webhooks, now, monthsAhead: 1, TestContext.Current.CancellationToken);
        await new PostgresWebhookStore(postgres.DataSource).StoreAsync(webhook, TestContext.Current.CancellationToken);

        Assert.Equal(["webhooks_y2032m12", "webhooks_y2033m01"], created);
        Assert.Equal("webhooks_y2033m01", await PartitionOfAsync(webhook.EventId));
    }

    [Fact]
    public async Task Creation_gives_up_behind_a_long_transaction_and_an_insert_made_while_it_waits_is_stored()
    {
        const string CreatorName = "partition-creator-behind-a-long-transaction";
        var receivedAt = new DateTimeOffset(2035, 5, 15, 12, 0, 0, TimeSpan.Zero);

        // Its own application name tells this creator's lock wait from those of APIs started by other test classes.
        await using var creatorDataSource = NpgsqlDataSource.Create(
            new NpgsqlConnectionStringBuilder(postgres.ConnectionString) { ApplicationName = CreatorName }.ConnectionString);
        var partitions = new MonthlyPartitions(creatorDataSource);
        var store = new PostgresWebhookStore(postgres.DataSource);

        await using (var blocker = await postgres.DataSource.OpenConnectionAsync(TestContext.Current.CancellationToken))
        await using (var longTransaction = await blocker.BeginTransactionAsync(TestContext.Current.CancellationToken))
        {
            await using var hold = new NpgsqlCommand("LOCK TABLE webhooks_default IN ACCESS SHARE MODE", blocker, longTransaction);
            await hold.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);

            var creation = Task.Run(() => partitions.EnsureAsync(PartitionedTable.Webhooks, receivedAt, monthsAhead: 0, TestContext.Current.CancellationToken));
            while (!creation.IsCompleted && !await IsWaitingForTheDefaultPartitionAsync(CreatorName))
            {
                await Task.Delay(TimeSpan.FromMilliseconds(20), TestContext.Current.CancellationToken);
            }

            var webhook = NewWebhook(receivedAt);
            var storing = store.StoreAsync(webhook, TestContext.Current.CancellationToken);
            var failure = await Assert.ThrowsAsync<PostgresException>(() => creation);

            Assert.Equal(PostgresErrorCodes.LockNotAvailable, failure.SqlState);
            Assert.Equal(StoreOutcome.Stored, await storing);
            Assert.Equal("webhooks_default", await PartitionOfAsync(webhook.EventId));
        }

        Assert.Equal(["webhooks_y2035m05"], await partitions.EnsureAsync(PartitionedTable.Webhooks, receivedAt, monthsAhead: 0, TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Two_replicas_creating_a_month_during_ingestion_lose_no_insert_and_strand_no_row()
    {
        const int Writers = 8;
        const int WebhooksPerWriter = 40;
        var receivedAt = new DateTimeOffset(2036, 2, 10, 12, 0, 0, TimeSpan.Zero);
        var partitions = new MonthlyPartitions(postgres.DataSource);
        var store = new PostgresWebhookStore(postgres.DataSource);

        var writers = Enumerable.Range(0, Writers).Select(_ => Task.Run(async () =>
        {
            for (var index = 0; index < WebhooksPerWriter; index++)
            {
                Assert.Equal(StoreOutcome.Stored, await store.StoreAsync(NewWebhook(receivedAt), TestContext.Current.CancellationToken));
            }
        })).ToList();
        var replicas = Enumerable.Range(0, 2)
            .Select(_ => Task.Run(() => partitions.EnsureAsync(PartitionedTable.Webhooks, receivedAt, monthsAhead: 0, TestContext.Current.CancellationToken)))
            .ToList();

        await Task.WhenAll(writers);
        var created = await Task.WhenAll(replicas);

        Assert.Equal(["webhooks_y2036m02"], created.SelectMany(names => names));
        Assert.Equal(0, await CountAsync("SELECT count(*) FROM ONLY webhooks_default WHERE received_at = $1", receivedAt));
        Assert.Equal(Writers * WebhooksPerWriter, await CountAsync("SELECT count(*) FROM webhooks_y2036m02 WHERE received_at = $1", receivedAt));
    }

    [Fact]
    public async Task The_api_creates_this_month_and_the_next_after_it_starts()
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2034, 6, 10, 0, 0, 0, TimeSpan.Zero));
        await using var factory = new HookGateApiFactory(postgres.ConnectionString) { Clock = clock };
        using var client = factory.CreateClient();

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(30));
        while (!await ExistsAsync("webhooks_y2034m07", timeout.Token))
        {
            // The service waits on the fake clock, so an attempt that failed is retried only when the clock moves.
            clock.Advance(TimeSpan.FromMinutes(1));
            await Task.Delay(TimeSpan.FromMilliseconds(50), timeout.Token);
        }

        Assert.True(await ExistsAsync("webhooks_y2034m06", timeout.Token));
    }

    private static IncomingWebhook NewWebhook(DateTimeOffset receivedAt) =>
        new(Guid.CreateVersion7(receivedAt), "partition-test", "github", Guid.NewGuid().ToString(), receivedAt, "{}"u8.ToArray());

    private async Task<long> CountAsync(string sql, DateTimeOffset receivedAt)
    {
        await using var command = postgres.DataSource.CreateCommand(sql);
        command.Parameters.Add(new NpgsqlParameter { Value = receivedAt });
        return (long)(await command.ExecuteScalarAsync(TestContext.Current.CancellationToken))!;
    }

    private async Task<string> PartitionOfAsync(Guid eventId)
    {
        await using var command = postgres.DataSource.CreateCommand("SELECT tableoid::regclass::text FROM webhooks WHERE id = $1");
        command.Parameters.Add(new NpgsqlParameter { Value = eventId });
        return (string)(await command.ExecuteScalarAsync(TestContext.Current.CancellationToken))!;
    }

    private async Task<bool> IsWaitingForTheDefaultPartitionAsync(string applicationName)
    {
        await using var command = postgres.DataSource.CreateCommand(
            """
            SELECT EXISTS (
                SELECT FROM pg_locks
                JOIN pg_stat_activity USING (pid)
                WHERE application_name = $1 AND relation = to_regclass('webhooks_default') AND NOT granted)
            """);
        command.Parameters.Add(new NpgsqlParameter { Value = applicationName });
        return (bool)(await command.ExecuteScalarAsync(TestContext.Current.CancellationToken))!;
    }

    private async Task<bool> ExistsAsync(string table, CancellationToken cancellationToken)
    {
        await using var command = postgres.DataSource.CreateCommand("SELECT to_regclass($1) IS NOT NULL");
        command.Parameters.Add(new NpgsqlParameter { Value = table });
        return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
    }
}
