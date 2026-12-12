using System.Security.Cryptography;
using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using HookGate.Core.Ingestion;
using HookGate.Core.Publishing;
using HookGate.Infrastructure.Ingestion;
using HookGate.Infrastructure.Messaging;
using HookGate.Infrastructure.Outbox;
using HookGate.IntegrationTests.Infrastructure;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using Npgsql;

namespace HookGate.IntegrationTests.Publishing;

// Each test gets a database of its own: a publisher claims every due row, including other tests' rows.
public sealed class OutboxPublisherTests(PostgresFixture postgres, KafkaFixture kafka) : IAsyncLifetime
{
    private static readonly DateTimeOffset ReceivedAt = new(2026, 12, 12, 9, 0, 0, TimeSpan.Zero);
    private static readonly TimeSpan MessageTimeout = TimeSpan.FromSeconds(30);

    private readonly FakeTimeProvider _clock = new(ReceivedAt.AddSeconds(5));
    private NpgsqlDataSource _database = null!;

    public async ValueTask InitializeAsync() =>
        _database = NpgsqlDataSource.Create(await postgres.CreateMigratedDatabaseAsync(TestContext.Current.CancellationToken));

    public ValueTask DisposeAsync() => _database.DisposeAsync();

    [Fact]
    public async Task Acknowledged_events_are_marked_published_and_reach_the_topic_with_their_envelope()
    {
        var kafkaOptions = Options.Create(new KafkaOptions { BootstrapServers = kafka.BootstrapServers, Topic = KafkaFixture.NewTopic() });
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = kafka.BootstrapServers }).Build();
        Assert.True(await new KafkaTopic(admin, kafkaOptions).CreateIfMissingAsync(TestContext.Current.CancellationToken));
        using var producer = new KafkaWebhookProducer(kafkaOptions, new KafkaProducerState(), NullLogger<KafkaWebhookProducer>.Instance);
        const string TraceParent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";
        var traced = await StoreAsync("""{"action":"opened"}""", TraceParent);
        var untraced = await StoreAsync("""{"action":"closed"}""");

        var pass = await Publisher(producer).PublishPendingAsync(TestContext.Current.CancellationToken);

        Assert.Equal(new OutboxPass(Claimed: 2, Published: 2), pass);
        Assert.Equal([_clock.GetUtcNow(), _clock.GetUtcNow()], await ColumnAsync<DateTimeOffset>("published_at"));

        var messages = TopicReader.Read(kafka.BootstrapServers, kafkaOptions.Value.Topic, count: 2, TimeSpan.FromSeconds(20))
            .ToDictionary(message => message.Message.Key);
        Assert.Equal(new[] { traced.EventId.ToString(), untraced.EventId.ToString() }.Order(), messages.Keys.Order());

        var tracedMessage = messages[traced.EventId.ToString()].Message;
        Assert.Equal(TraceParent, Encoding.ASCII.GetString(tracedMessage.Headers.GetLastBytes("traceparent")));
        using var envelope = JsonDocument.Parse(tracedMessage.Value);
        Assert.Equal(traced.TenantId, envelope.RootElement.GetProperty("tenantId").GetString());
        Assert.Equal(traced.DeliveryId, envelope.RootElement.GetProperty("deliveryId").GetString());
        Assert.Equal("opened", envelope.RootElement.GetProperty("body").GetProperty("action").GetString());
        Assert.False(messages[untraced.EventId.ToString()].Message.Headers.TryGetLastBytes("traceparent", out _));
    }

    [Fact]
    public async Task A_published_row_is_not_published_again()
    {
        await StoreAsync("""{"n":1}""");
        var producer = new ScriptedProducer();
        var publisher = Publisher(producer);

        await publisher.PublishPendingAsync(TestContext.Current.CancellationToken);
        var second = await publisher.PublishPendingAsync(TestContext.Current.CancellationToken);

        Assert.Equal(new OutboxPass(0, 0), second);
        Assert.Single(producer.Acknowledged);
    }

    [Fact]
    public async Task An_event_the_broker_does_not_acknowledge_is_retried_after_its_backoff_while_the_others_are_marked()
    {
        var first = await StoreAsync("""{"n":1}""");
        var refused = await StoreAsync("""{"n":2}""");
        var third = await StoreAsync("""{"n":3}""");
        var failing = new ScriptedProducer((webhookEvent, _) =>
            webhookEvent.Id == refused.EventId ? throw new KafkaException(ErrorCode.Local_MsgTimedOut) : Task.CompletedTask);

        var pass = await Publisher(failing).PublishPendingAsync(TestContext.Current.CancellationToken);

        Assert.Equal(new OutboxPass(Claimed: 3, Published: 2), pass);
        Assert.Equal([first.EventId, third.EventId], failing.Acknowledged.Order());
        Assert.Equal([refused.EventId], await UnpublishedAsync());
        Assert.Equal([1], await ColumnAsync<int>("attempts", "published_at IS NULL"));
        Assert.Contains("Message timed out", Assert.Single(await ColumnAsync<string>("last_error", "published_at IS NULL")), StringComparison.Ordinal);

        var healthy = new ScriptedProducer();
        Assert.Equal(new OutboxPass(0, 0), await Publisher(healthy).PublishPendingAsync(TestContext.Current.CancellationToken));

        _clock.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal(new OutboxPass(1, 1), await Publisher(healthy).PublishPendingAsync(TestContext.Current.CancellationToken));
        Assert.Equal([refused.EventId], healthy.Acknowledged);
        Assert.Empty(await UnpublishedAsync());
    }

    [Fact]
    public async Task Failing_rows_do_not_hold_back_the_rows_behind_them()
    {
        var stuck = new[] { await StoreAsync("""{"n":1}"""), await StoreAsync("""{"n":2}""") };
        var behind = await StoreAsync("""{"n":3}""");
        var producer = new ScriptedProducer((webhookEvent, _) =>
            stuck.Any(webhook => webhook.EventId == webhookEvent.Id) ? throw new KafkaException(ErrorCode.Local_MsgTimedOut) : Task.CompletedTask);
        var publisher = Publisher(producer, batchSize: 2);

        Assert.Equal(new OutboxPass(2, 0), await publisher.PublishPendingAsync(TestContext.Current.CancellationToken));
        Assert.Equal(new OutboxPass(1, 1), await publisher.PublishPendingAsync(TestContext.Current.CancellationToken));

        Assert.Equal([behind.EventId], producer.Acknowledged);
    }

    [Fact]
    public async Task An_event_the_broker_will_never_take_is_parked_and_not_claimed_again()
    {
        var rejected = await StoreAsync("""{"n":1}""");
        var other = await StoreAsync("""{"n":2}""");
        var producer = new ScriptedProducer((webhookEvent, _) =>
            webhookEvent.Id == rejected.EventId ? throw new WebhookEventRejectedException("too large") : Task.CompletedTask);
        var publisher = Publisher(producer);

        Assert.Equal(new OutboxPass(Claimed: 2, Published: 1, Parked: 1), await publisher.PublishPendingAsync(TestContext.Current.CancellationToken));

        _clock.Advance(TimeSpan.FromDays(1));
        Assert.Equal(new OutboxPass(0, 0), await publisher.PublishPendingAsync(TestContext.Current.CancellationToken));
        Assert.Equal([other.EventId], producer.Acknowledged);
        Assert.Equal(["too large"], await ColumnAsync<string>("last_error", "parked_at IS NOT NULL"));
    }

    [Fact]
    public async Task An_event_larger_than_the_topic_accepts_is_parked_while_the_others_are_published()
    {
        var name = KafkaFixture.NewTopic();
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = kafka.BootstrapServers }).Build();
        await admin.CreateTopicsAsync([new TopicSpecification
        {
            Name = name,
            NumPartitions = 1,
            ReplicationFactor = 1,
            Configs = new Dictionary<string, string> { ["max.message.bytes"] = "1048576" },
        }]);
        var kafkaOptions = Options.Create(new KafkaOptions { BootstrapServers = kafka.BootstrapServers, Topic = name });
        using var producer = new KafkaWebhookProducer(kafkaOptions, new KafkaProducerState(), NullLogger<KafkaWebhookProducer>.Instance);
        // Random text, so compression can't bring it under the topic's limit.
        var large = await StoreAsync($$"""{"pad":"{{Convert.ToHexString(RandomNumberGenerator.GetBytes(768 * 1024))}}"}""");
        var small = await StoreAsync("""{"n":1}""");

        var pass = await Publisher(producer).PublishPendingAsync(TestContext.Current.CancellationToken);

        Assert.Equal(new OutboxPass(Claimed: 2, Published: 1, Parked: 1), pass);
        Assert.Equal([large.EventId], await ColumnAsync<Guid>("event_id", "parked_at IS NOT NULL"));
        Assert.Equal(small.EventId.ToString(), Assert.Single(TopicReader.Read(kafka.BootstrapServers, name, count: 1, TimeSpan.FromSeconds(20))).Message.Key);
    }

    [Fact]
    public async Task One_pass_can_record_parked_and_retried_rows_together()
    {
        var rejected = await StoreAsync("""{"n":1}""");
        var refused = await StoreAsync("""{"n":2}""");
        var producer = new ScriptedProducer((webhookEvent, _) =>
            webhookEvent.Id == rejected.EventId
                ? throw new WebhookEventRejectedException("too large")
                : throw new KafkaException(ErrorCode.Local_MsgTimedOut));

        var pass = await Publisher(producer).PublishPendingAsync(TestContext.Current.CancellationToken);

        Assert.Equal(new OutboxPass(Claimed: 2, Published: 0, Parked: 1), pass);
        Assert.Equal([rejected.EventId], await ColumnAsync<Guid>("event_id", "parked_at IS NOT NULL"));
        Assert.Equal([refused.EventId], await ColumnAsync<Guid>("event_id", "parked_at IS NULL AND published_at IS NULL"));
        Assert.Equal([1, 1], await ColumnAsync<int>("attempts"));
    }

    [Fact]
    public async Task A_row_whose_webhook_is_gone_is_parked()
    {
        await using (var orphan = _database.CreateCommand(
            "INSERT INTO outbox (event_id, event_received_at, created_at, available_at, body_bytes) VALUES (gen_random_uuid(), $1, $1, $1, 2)"))
        {
            orphan.Parameters.Add(new NpgsqlParameter { Value = ReceivedAt });
            await orphan.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        var producer = new ScriptedProducer();
        var pass = await Publisher(producer).PublishPendingAsync(TestContext.Current.CancellationToken);

        Assert.Equal(new OutboxPass(Claimed: 1, Published: 0, Parked: 1), pass);
        Assert.Empty(producer.Acknowledged);
    }

    [Fact]
    public async Task Rows_leased_by_one_publisher_are_skipped_by_another_until_the_lease_runs_out()
    {
        var stored = await StoreAsync("""{"n":1}""");
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var stalled = new ScriptedProducer(async (_, _) =>
        {
            entered.SetResult();
            await release.Task;
        });
        var other = new ScriptedProducer();

        var stalledPass = Publisher(stalled).PublishPendingAsync(TestContext.Current.CancellationToken);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
        Assert.Equal(new OutboxPass(0, 0), await Publisher(other).PublishPendingAsync(TestContext.Current.CancellationToken));

        _clock.Advance(MessageTimeout + TimeSpan.FromMinutes(1));
        var takeover = await Publisher(other).PublishPendingAsync(TestContext.Current.CancellationToken);
        var markedAt = _clock.GetUtcNow();
        _clock.Advance(TimeSpan.FromSeconds(1));
        release.SetResult();
        await stalledPass;

        Assert.Equal(new OutboxPass(1, 1), takeover);
        Assert.Equal([stored.EventId], other.Acknowledged);
        Assert.Equal([stored.EventId], stalled.Acknowledged);
        Assert.Equal([markedAt], await ColumnAsync<DateTimeOffset>("published_at"));
    }

    [Fact]
    public async Task A_pass_stopped_after_handing_events_over_still_records_their_outcome()
    {
        var stored = await StoreAsync("""{"n":1}""");
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var producer = new ScriptedProducer((_, _) =>
        {
            stop.Cancel();
            return Task.CompletedTask;
        });

        var pass = await Publisher(producer).PublishPendingAsync(stop.Token);

        Assert.Equal(new OutboxPass(1, 1), pass);
        Assert.Equal([stored.EventId], producer.Acknowledged);
        Assert.Empty(await UnpublishedAsync());
    }

    [Fact]
    public async Task A_pass_claims_at_most_the_batch_size_oldest_first()
    {
        var first = await StoreAsync("""{"n":1}""");
        var second = await StoreAsync("""{"n":2}""");
        var third = await StoreAsync("""{"n":3}""");
        var producer = new ScriptedProducer();
        var publisher = Publisher(producer, batchSize: 2);

        Assert.Equal(new OutboxPass(2, 2), await publisher.PublishPendingAsync(TestContext.Current.CancellationToken));
        Assert.Equal([first.EventId, second.EventId], producer.Acknowledged.Order());
        Assert.Equal(new OutboxPass(1, 1), await publisher.PublishPendingAsync(TestContext.Current.CancellationToken));
        Assert.Equal([third.EventId], producer.Acknowledged.Skip(2));
    }

    [Fact]
    public async Task A_pass_stops_claiming_once_the_bodies_reach_the_byte_budget()
    {
        var padding = new string('x', 40 * 1024);
        for (var i = 0; i < 3; i++)
        {
            await StoreAsync($$"""{"pad":"{{padding}}"}""");
        }

        var publisher = Publisher(new ScriptedProducer(), maxBatchBytes: 64 * 1024);

        Assert.Equal(2, (await publisher.PublishPendingAsync(TestContext.Current.CancellationToken)).Claimed);
        Assert.Equal(1, (await publisher.PublishPendingAsync(TestContext.Current.CancellationToken)).Claimed);
    }

    private OutboxPublisher Publisher(IWebhookEventProducer producer, int batchSize = 100, int maxBatchBytes = 8 * 1024 * 1024) =>
        new(
            _database,
            producer,
            Options.Create(new OutboxOptions { BatchSize = batchSize, MaxBatchBytes = maxBatchBytes }),
            Options.Create(new KafkaOptions { BootstrapServers = "unused", MessageTimeout = MessageTimeout }),
            _clock,
            NullLogger<OutboxPublisher>.Instance);

    private async Task<IncomingWebhook> StoreAsync(string body, string? traceParent = null)
    {
        var webhook = new IncomingWebhook(
            Guid.CreateVersion7(),
            "acme",
            "github",
            Guid.NewGuid().ToString(),
            ReceivedAt,
            Encoding.UTF8.GetBytes(body),
            traceParent);
        Assert.Equal(StoreOutcome.Stored, await new PostgresWebhookStore(_database).StoreAsync(webhook, TestContext.Current.CancellationToken));
        return webhook;
    }

    private Task<List<Guid>> UnpublishedAsync() => ColumnAsync<Guid>("event_id", "published_at IS NULL");

    private async Task<List<T>> ColumnAsync<T>(string column, string filter = "true")
    {
        // Column and filter come from the test code above, never from input.
        await using var command = _database.CreateCommand($"SELECT {column} FROM outbox WHERE {filter} ORDER BY id");
        await using var reader = await command.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        var values = new List<T>();
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
        {
            values.Add(reader.GetFieldValue<T>(0));
        }

        return values;
    }
}
