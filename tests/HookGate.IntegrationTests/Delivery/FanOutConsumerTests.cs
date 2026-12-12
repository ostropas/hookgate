using System.Text;
using Confluent.Kafka;
using HookGate.Core.Publishing;
using HookGate.Infrastructure.FanOut;
using HookGate.Infrastructure.Messaging;
using HookGate.IntegrationTests.Infrastructure;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;

namespace HookGate.IntegrationTests.Delivery;

public sealed class FanOutConsumerTests(PostgresFixture postgres, KafkaFixture kafka) : IAsyncLifetime
{
    private const string TraceParent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01";

    private readonly string _topic = KafkaFixture.NewTopic();
    private readonly string _group = $"fanout-{Guid.NewGuid():n}";
    private NpgsqlDataSource _database = null!;

    public async ValueTask InitializeAsync()
    {
        _database = NpgsqlDataSource.Create(await postgres.CreateMigratedDatabaseAsync(TestContext.Current.CancellationToken));
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = kafka.BootstrapServers }).Build();
        await new KafkaTopic(admin, Options.Create(new KafkaOptions { BootstrapServers = kafka.BootstrapServers, Topic = _topic, TopicPartitions = 1 }))
            .CreateIfMissingAsync(TestContext.Current.CancellationToken);
    }

    public ValueTask DisposeAsync() => _database.DisposeAsync();

    [Fact]
    public async Task Each_event_becomes_one_delivery_per_active_subscription_of_its_tenant_and_provider_before_the_offset_is_committed()
    {
        var first = await DeliveryData.AddSubscriptionAsync(_database, new Uri("https://a.example/hooks"));
        var second = await DeliveryData.AddSubscriptionAsync(_database, new Uri("https://b.example/hooks"));
        await DeliveryData.AddSubscriptionAsync(_database, new Uri("https://c.example/hooks"), active: false);
        await DeliveryData.AddSubscriptionAsync(_database, new Uri("https://d.example/hooks"), tenant: "globex");
        await DeliveryData.AddSubscriptionAsync(_database, new Uri("https://e.example/hooks"), provider: "stripe");
        var webhookEvent = NewEvent();
        await ProduceAsync(WebhookEnvelope.Serialize(webhookEvent), TraceParent);

        await RunConsumerUntilAsync(new PostgresDeliveryFanOut(_database, TimeProvider.System), committed: 1);

        var deliveries = await DeliveryData.DeliveriesAsync(_database);
        Assert.Equal([first, second], deliveries.Select(delivery => delivery.SubscriptionId).Order());
        Assert.All(deliveries, delivery => Assert.Equal((webhookEvent.Id, "pending", 0), (delivery.EventId, delivery.Status, delivery.Attempts)));
        Assert.Equal([TraceParent, TraceParent], await ScalarsAsync("SELECT traceparent FROM deliveries"));
        Assert.Equal([webhookEvent.ReceivedAt, webhookEvent.ReceivedAt], await TimesAsync("SELECT event_received_at FROM deliveries"));
    }

    [Fact]
    public async Task A_trace_context_that_is_not_valid_is_dropped_and_the_event_is_still_fanned_out()
    {
        await DeliveryData.AddSubscriptionAsync(_database, new Uri("https://a.example/hooks"));
        await ProduceAsync(WebhookEnvelope.Serialize(NewEvent()), "00-" + new string('a', 200));

        await RunConsumerUntilAsync(new PostgresDeliveryFanOut(_database, TimeProvider.System), committed: 1);

        Assert.Single(await DeliveryData.DeliveriesAsync(_database));
        Assert.Equal([null], await ScalarsAsync("SELECT traceparent FROM deliveries"));
    }

    [Fact]
    public async Task A_message_consumed_again_adds_no_second_delivery()
    {
        await DeliveryData.AddSubscriptionAsync(_database, new Uri("https://a.example/hooks"));
        var envelope = WebhookEnvelope.Serialize(NewEvent());
        await ProduceAsync(envelope);
        await ProduceAsync(envelope);

        await RunConsumerUntilAsync(new PostgresDeliveryFanOut(_database, TimeProvider.System), committed: 2);

        Assert.Single(await DeliveryData.DeliveriesAsync(_database));
    }

    [Fact]
    public async Task When_postgres_fails_the_offset_is_not_committed_and_the_batch_is_consumed_again()
    {
        await DeliveryData.AddSubscriptionAsync(_database, new Uri("https://a.example/hooks"));
        await ProduceAsync(WebhookEnvelope.Serialize(NewEvent()));
        var fanOut = new FailingFanOut(new PostgresDeliveryFanOut(_database, TimeProvider.System), failures: 1);
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var consumer = Consumer(fanOut);
        var running = Task.Run(() => consumer.RunAsync(cancellation.Token), TestContext.Current.CancellationToken);

        await EventuallyAsync(() => Task.FromResult(fanOut.Calls >= 1));
        Assert.Equal(Offset.Unset, CommittedOffset());
        await EventuallyAsync(() => Task.FromResult(CommittedOffset() == 1));
        await cancellation.CancelAsync();
        await running;

        Assert.Equal(2, fanOut.Calls);
        Assert.Single(await DeliveryData.DeliveriesAsync(_database));
    }

    [Fact]
    public async Task An_event_without_subscriptions_and_an_unreadable_message_are_committed_without_deliveries()
    {
        await DeliveryData.AddSubscriptionAsync(_database, new Uri("https://a.example/hooks"), tenant: "globex");
        await ProduceAsync(Encoding.UTF8.GetBytes("""{"not":"an envelope"}"""));
        await ProduceAsync(WebhookEnvelope.Serialize(NewEvent()));

        await RunConsumerUntilAsync(new PostgresDeliveryFanOut(_database, TimeProvider.System), committed: 2);

        Assert.Empty(await DeliveryData.DeliveriesAsync(_database));
    }

    private static WebhookEvent NewEvent() => new(
        Guid.CreateVersion7(),
        "acme",
        "github",
        Guid.NewGuid().ToString(),
        new DateTimeOffset(2026, 12, 12, 9, 30, 15, 123, TimeSpan.Zero).AddTicks(4560),
        """{"action":"opened"}""",
        null);

    private async Task ProduceAsync(byte[] value, string? traceParent = null)
    {
        using var producer = new ProducerBuilder<string, byte[]>(new ProducerConfig { BootstrapServers = kafka.BootstrapServers }).Build();
        var headers = new Headers();
        if (traceParent is not null)
        {
            headers.Add(KafkaWebhookProducer.TraceParentHeader, Encoding.ASCII.GetBytes(traceParent));
        }

        await producer.ProduceAsync(_topic, new Message<string, byte[]> { Key = "k", Value = value, Headers = headers }, TestContext.Current.CancellationToken);
    }

    private FanOutConsumer Consumer(IDeliveryFanOut fanOut) => new(
        fanOut,
        Options.Create(new KafkaOptions { BootstrapServers = kafka.BootstrapServers, Topic = _topic, ConsumerGroup = _group }),
        Options.Create(new FanOutOptions()),
        TimeProvider.System,
        NullLogger<FanOutConsumer>.Instance);

    private async Task RunConsumerUntilAsync(IDeliveryFanOut fanOut, long committed)
    {
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        var consumer = Consumer(fanOut);
        var running = Task.Run(() => consumer.RunAsync(cancellation.Token), TestContext.Current.CancellationToken);
        try
        {
            await EventuallyAsync(() => Task.FromResult(CommittedOffset() == committed));
        }
        finally
        {
            await cancellation.CancelAsync();
            await running;
        }
    }

    // A group the broker has only just seen may have no coordinator yet; that answer is retried, not failed on.
    private Offset CommittedOffset()
    {
        using var reader = new ConsumerBuilder<Ignore, Ignore>(new ConsumerConfig { BootstrapServers = kafka.BootstrapServers, GroupId = _group }).Build();
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
        while (true)
        {
            try
            {
                return reader.Committed([new TopicPartition(_topic, 0)], TimeSpan.FromSeconds(5)).Single().Offset;
            }
            catch (KafkaException exception) when (
                exception.Error.Code is ErrorCode.NotCoordinatorForGroup or ErrorCode.GroupLoadInProgress or ErrorCode.GroupCoordinatorNotAvailable
                && DateTime.UtcNow < deadline)
            {
                Thread.Sleep(200);
            }
        }
    }

    private static async Task EventuallyAsync(Func<Task<bool>> condition)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
        while (!await condition())
        {
            Assert.True(DateTime.UtcNow < deadline, "The condition did not hold in time.");
            await Task.Delay(100, TestContext.Current.CancellationToken);
        }
    }

    private async Task<List<string?>> ScalarsAsync(string sql)
    {
        await using var command = _database.CreateCommand(sql);
        await using var reader = await command.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        var values = new List<string?>();
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
        {
            values.Add(reader.IsDBNull(0) ? null : reader.GetString(0));
        }

        return values;
    }

    private async Task<List<DateTimeOffset>> TimesAsync(string sql)
    {
        await using var command = _database.CreateCommand(sql);
        await using var reader = await command.ExecuteReaderAsync(TestContext.Current.CancellationToken);
        var values = new List<DateTimeOffset>();
        while (await reader.ReadAsync(TestContext.Current.CancellationToken))
        {
            values.Add(reader.GetFieldValue<DateTimeOffset>(0));
        }

        return values;
    }

    private sealed class FailingFanOut(IDeliveryFanOut inner, int failures) : IDeliveryFanOut
    {
        private int _calls;

        public int Calls => Volatile.Read(ref _calls);

        public Task<int> InsertAsync(IReadOnlyList<FanOutEvent> events, CancellationToken cancellationToken) =>
            Interlocked.Increment(ref _calls) <= failures
                ? throw new NpgsqlException("The test fails this insert.")
                : inner.InsertAsync(events, cancellationToken);
    }
}
