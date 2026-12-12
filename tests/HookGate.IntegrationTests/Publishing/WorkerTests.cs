using System.Net;
using System.Text.Json;
using Confluent.Kafka;
using HookGate.Core.Ingestion;
using HookGate.Infrastructure.Ingestion;
using HookGate.Infrastructure.Messaging;
using HookGate.IntegrationTests.Infrastructure;
using HookGate.IntegrationTests.Ingestion;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using Npgsql;

namespace HookGate.IntegrationTests.Publishing;

public sealed class WorkerTests(PostgresFixture postgres, KafkaFixture kafka)
{
    [Fact]
    public async Task A_webhook_accepted_by_the_api_is_published_by_the_worker_on_its_notification()
    {
        var connectionString = await postgres.CreateMigratedDatabaseAsync(TestContext.Current.CancellationToken);
        var topic = KafkaFixture.NewTopic();

        // The poll would come long after the test gives up, so only the NOTIFY can publish the webhook in time.
        await using var worker = new HookGateWorkerFactory(connectionString, kafka.BootstrapServers)
        {
            Settings = { ["Kafka:Topic"] = topic, ["Outbox:PollInterval"] = "00:05:00" },
        };
        using var workerClient = worker.CreateClient();
        await WaitUntilReadyAsync(workerClient);

        await using var api = new HookGateApiFactory(connectionString);
        using var apiClient = api.CreateClient();
        await using (var database = NpgsqlDataSource.Create(connectionString))
        await using (var addSecret = database.CreateCommand(
            "INSERT INTO tenant_secrets (tenant_id, provider, secret, created_at) VALUES ('acme', 'github', $1, now() - interval '1 day')"))
        {
            addSecret.Parameters.Add(new NpgsqlParameter { Value = IngestionHarness.Secret });
            await addSecret.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        var deliveryId = IngestionHarness.NewDeliveryId();
        using var request = SignedRequest.GitHub("acme", IngestionHarness.Secret, deliveryId, """{"action":"opened"}""");
        using var response = await apiClient.SendAsync(request, TestContext.Current.CancellationToken);
        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);

        var message = Assert.Single(TopicReader.Read(kafka.BootstrapServers, topic, count: 1, TimeSpan.FromSeconds(20))).Message;
        using var envelope = JsonDocument.Parse(message.Value);
        Assert.Equal(deliveryId, envelope.RootElement.GetProperty("deliveryId").GetString());
        Assert.Equal(envelope.RootElement.GetProperty("id").GetString(), message.Key);
    }

    [Fact]
    public async Task A_backlog_larger_than_a_batch_is_drained_without_waiting_for_the_poll()
    {
        var connectionString = await postgres.CreateMigratedDatabaseAsync(TestContext.Current.CancellationToken);
        await using (var database = NpgsqlDataSource.Create(connectionString))
        {
            var store = new PostgresWebhookStore(database);
            for (var i = 0; i < 5; i++)
            {
                var webhook = new IncomingWebhook(
                    Guid.CreateVersion7(), "acme", "github", Guid.NewGuid().ToString(), DateTimeOffset.UtcNow, "{}"u8.ToArray());
                await store.StoreAsync(webhook, TestContext.Current.CancellationToken);
            }
        }

        var topic = KafkaFixture.NewTopic();
        await using var worker = new HookGateWorkerFactory(connectionString, kafka.BootstrapServers)
        {
            Settings = { ["Kafka:Topic"] = topic, ["Outbox:BatchSize"] = "2", ["Outbox:PollInterval"] = "00:05:00" },
        };
        using var client = worker.CreateClient();
        await WaitUntilReadyAsync(client);

        Assert.Equal(5, TopicReader.Read(kafka.BootstrapServers, topic, count: 5, TimeSpan.FromSeconds(30)).Count);
    }

    [Fact]
    public async Task A_fatal_producer_error_makes_the_worker_unready_and_stops_it_without_waiting_for_the_poll()
    {
        var connectionString = await postgres.CreateMigratedDatabaseAsync(TestContext.Current.CancellationToken);
        await using var worker = new HookGateWorkerFactory(connectionString, kafka.BootstrapServers)
        {
            Settings = { ["Kafka:Topic"] = KafkaFixture.NewTopic(), ["Outbox:PollInterval"] = "00:05:00" },
        };
        using var client = worker.CreateClient();
        await WaitUntilReadyAsync(client);
        var lifetime = worker.Services.GetRequiredService<IHostApplicationLifetime>();
        var stopping = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var registration = lifetime.ApplicationStopping.Register(stopping.SetResult);

        worker.Services.GetRequiredService<KafkaProducerState>().Report(new Error(ErrorCode.Local_Fatal, "test", isFatal: true));

        try
        {
            using var ready = await client.GetAsync(new Uri("/health/ready", UriKind.Relative), TestContext.Current.CancellationToken);
            Assert.Equal(HttpStatusCode.ServiceUnavailable, ready.StatusCode);
            await stopping.Task.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);
            Assert.Equal(1, Environment.ExitCode);
        }
        finally
        {
            Environment.ExitCode = 0;
        }
    }

    [Fact]
    public async Task Ready_is_unavailable_while_kafka_is_unreachable()
    {
        var connectionString = await postgres.CreateMigratedDatabaseAsync(TestContext.Current.CancellationToken);
        await using var worker = new HookGateWorkerFactory(connectionString, "127.0.0.1:1")
        {
            Settings = { ["Kafka:Topic"] = KafkaFixture.NewTopic() },
        };
        using var client = worker.CreateClient();

        using var live = await client.GetAsync(new Uri("/health/live", UriKind.Relative), TestContext.Current.CancellationToken);
        using var ready = await client.GetAsync(new Uri("/health/ready", UriKind.Relative), TestContext.Current.CancellationToken);
        var body = JsonDocument.Parse(await ready.Content.ReadAsStringAsync(TestContext.Current.CancellationToken));

        Assert.Equal(HttpStatusCode.OK, live.StatusCode);
        Assert.Equal(HttpStatusCode.ServiceUnavailable, ready.StatusCode);
        Assert.Equal("Unhealthy", body.RootElement.GetProperty("checks").GetProperty("kafka").GetProperty("status").GetString());
        Assert.Equal("Healthy", body.RootElement.GetProperty("checks").GetProperty("postgres").GetProperty("status").GetString());
    }

    [Fact]
    public void Startup_fails_fast_without_kafka_bootstrap_servers()
    {
        using var worker = new HookGateWorkerFactory(postgres.ConnectionString, kafkaBootstrapServers: "");

        var exception = Assert.ThrowsAny<OptionsValidationException>(() => worker.CreateClient());

        Assert.Contains("BootstrapServers", exception.Message, StringComparison.Ordinal);
    }

    private static async Task WaitUntilReadyAsync(HttpClient client)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestContext.Current.CancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(30));
        while (true)
        {
            using var response = await client.GetAsync(new Uri("/health/ready", UriKind.Relative), timeout.Token);
            if (response.StatusCode == HttpStatusCode.OK)
            {
                return;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(200), timeout.Token);
        }
    }
}
