using System.Net;
using System.Text.Json;
using HookGate.Core.Delivery;
using HookGate.Infrastructure.Persistence;
using HookGate.IntegrationTests.Infrastructure;
using HookGate.IntegrationTests.Ingestion;
using Microsoft.Extensions.Options;
using Npgsql;

namespace HookGate.IntegrationTests.Delivery;

public sealed class EndToEndTests(PostgresFixture postgres, KafkaFixture kafka)
{
    [Fact]
    public async Task A_webhook_accepted_by_the_api_reaches_the_subscriber_signed_and_is_recorded_as_delivered()
    {
        var connectionString = await postgres.CreateMigratedDatabaseAsync(TestContext.Current.CancellationToken);
        await using var database = NpgsqlDataSource.Create(connectionString);
        await using var subscriber = await TestSubscriber.StartAsync();
        await DeliveryData.AddSubscriptionAsync(database, subscriber.Url());
        await using (var addSecret = database.CreateCommand(
            "INSERT INTO tenant_secrets (tenant_id, provider, secret, created_at) VALUES ('acme', 'github', $1, now() - interval '1 day')"))
        {
            addSecret.Parameters.Add(new NpgsqlParameter { Value = IngestionHarness.Secret });
            await addSecret.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        await using var worker = new HookGateWorkerFactory(connectionString, kafka.BootstrapServers)
        {
            Settings =
            {
                ["Kafka:Topic"] = KafkaFixture.NewTopic(),
                ["Kafka:ConsumerGroup"] = $"fanout-{Guid.NewGuid():n}",
                ["Delivery:AllowPrivateNetworks"] = "true",
            },
            ConfigureServices = subscriber.Trust,
        };
        using var workerClient = worker.CreateClient();
        await using var api = new HookGateApiFactory(connectionString);
        using var apiClient = api.CreateClient();

        var deliveryId = IngestionHarness.NewDeliveryId();
        using var request = SignedRequest.GitHub("acme", IngestionHarness.Secret, deliveryId, """{"action":"opened"}""");
        using var response = await apiClient.SendAsync(request, TestContext.Current.CancellationToken);
        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);

        var received = await subscriber.WaitForRequestAsync(TimeSpan.FromSeconds(60));
        using var envelope = JsonDocument.Parse(received.Body);
        Assert.Equal(deliveryId, envelope.RootElement.GetProperty("deliveryId").GetString());
        Assert.Equal(envelope.RootElement.GetProperty("id").GetString(), received.Headers[StandardWebhookSignature.IdHeader]);
        Assert.True(StandardWebhookSignature.TryDecodeSecret(DeliveryData.Secret, out var key));
        Assert.Equal(
            StandardWebhookSignature.Sign(
                received.Headers[StandardWebhookSignature.IdHeader],
                long.Parse(received.Headers[StandardWebhookSignature.TimestampHeader], System.Globalization.CultureInfo.InvariantCulture),
                received.Body,
                [key]),
            received.Headers[StandardWebhookSignature.SignatureHeader]);

        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
        DeliveryRow delivery;
        while ((delivery = Assert.Single(await DeliveryData.DeliveriesAsync(database))).Status != DeliveryStatus.Delivered)
        {
            Assert.True(DateTime.UtcNow < deadline, $"The delivery is still {delivery.Status}.");
            await Task.Delay(100, TestContext.Current.CancellationToken);
        }
    }

    [Fact]
    public async Task A_request_in_flight_when_the_worker_stops_finishes_and_its_outcome_is_recorded()
    {
        var connectionString = await postgres.CreateMigratedDatabaseAsync(TestContext.Current.CancellationToken);
        await using var database = NpgsqlDataSource.Create(connectionString);
        await using var subscriber = await TestSubscriber.StartAsync();
        var arrived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        subscriber.Respond = async _ =>
        {
            arrived.TrySetResult();
            await Task.Delay(TimeSpan.FromSeconds(2));
            return 200;
        };
        await DeliveryData.AddSubscriptionAsync(database, subscriber.Url());
        var worker = new HookGateWorkerFactory(connectionString, kafka.BootstrapServers)
        {
            Settings =
            {
                ["Kafka:Topic"] = KafkaFixture.NewTopic(),
                ["Kafka:ConsumerGroup"] = $"fanout-{Guid.NewGuid():n}",
                ["Delivery:AllowPrivateNetworks"] = "true",
            },
            ConfigureServices = subscriber.Trust,
        };
        try
        {
            using var client = worker.CreateClient();
            await DeliveryData.StoreAndFanOutAsync(database, TimeProvider.System);
            await arrived.Task.WaitAsync(TimeSpan.FromSeconds(30), TestContext.Current.CancellationToken);
        }
        finally
        {
            await worker.DisposeAsync();
        }

        var delivery = Assert.Single(await DeliveryData.DeliveriesAsync(database));
        Assert.Equal((DeliveryStatus.Delivered, 1, 200), (delivery.Status, delivery.Attempts, delivery.LastStatusCode));
    }

    [Fact]
    public void The_worker_does_not_start_when_webhooks_are_kept_for_less_time_than_a_delivery_can_be_retried()
    {
        using var worker = new HookGateWorkerFactory(postgres.ConnectionString, kafka.BootstrapServers)
        {
            Settings = { ["Retention:Webhooks"] = "1.00:00:00" },
        };

        var exception = Assert.ThrowsAny<OptionsValidationException>(() => worker.CreateClient());

        Assert.Contains("Retention:Webhooks", exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void The_worker_does_not_start_when_one_attempt_may_take_as_long_as_the_whole_request()
    {
        using var worker = new HookGateWorkerFactory(postgres.ConnectionString, kafka.BootstrapServers)
        {
            Settings = { ["Delivery:AttemptTimeout"] = "00:00:30", ["Delivery:RequestTimeout"] = "00:00:30" },
        };

        var exception = Assert.ThrowsAny<OptionsValidationException>(() => worker.CreateClient());

        Assert.Contains("RequestTimeout", exception.Message, StringComparison.Ordinal);
    }
}
