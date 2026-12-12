using System.Text;
using System.Text.Json;
using HookGate.Core.Delivery;
using HookGate.Infrastructure;
using HookGate.Infrastructure.Delivery;
using HookGate.Infrastructure.Persistence;
using HookGate.IntegrationTests.Infrastructure;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
using Npgsql;

namespace HookGate.IntegrationTests.Delivery;

// Each test gets a database of its own: an executor claims every due delivery, including other tests' ones.
public sealed class DeliveryExecutorTests(PostgresFixture postgres) : IAsyncLifetime
{
    private readonly FakeTimeProvider _clock = new(new DateTimeOffset(2026, 12, 12, 9, 0, 0, TimeSpan.Zero));
    private NpgsqlDataSource _database = null!;
    private TestSubscriber _subscriber = null!;

    public async ValueTask InitializeAsync()
    {
        _database = NpgsqlDataSource.Create(await postgres.CreateMigratedDatabaseAsync(TestContext.Current.CancellationToken));
        _subscriber = await TestSubscriber.StartAsync();
    }

    public async ValueTask DisposeAsync()
    {
        await _subscriber.DisposeAsync();
        await _database.DisposeAsync();
    }

    [Fact]
    public async Task A_delivery_is_posted_with_the_envelope_and_a_standard_webhooks_signature_and_marked_delivered()
    {
        await DeliveryData.AddSubscriptionAsync(_database, _subscriber.Url());
        var webhook = await DeliveryData.StoreAndFanOutAsync(_database, _clock, """{"action":"opened"}""");
        await using var services = Services();
        var executor = services.GetRequiredService<DeliveryExecutor>();

        var outcomes = await executor.DeliverAsync(await executor.ClaimAsync(10, TestContext.Current.CancellationToken));

        Assert.Equal([DeliveryOutcome.Delivered], outcomes);
        var request = Assert.Single(_subscriber.Received);
        Assert.Equal("POST", request.Method);
        Assert.Equal("/hooks", request.Path);
        Assert.Equal(webhook.EventId.ToString(), request.Headers["webhook-id"]);
        Assert.Equal(_clock.GetUtcNow().ToUnixTimeSeconds().ToString(System.Globalization.CultureInfo.InvariantCulture), request.Headers["webhook-timestamp"]);
        Assert.True(StandardWebhookSignature.TryDecodeSecret(DeliveryData.Secret, out var key));
        Assert.Equal(
            StandardWebhookSignature.Sign(webhook.EventId.ToString(), _clock.GetUtcNow().ToUnixTimeSeconds(), request.Body, [key]),
            request.Headers["webhook-signature"]);
        Assert.False(request.Headers.ContainsKey("traceparent"));

        using var envelope = JsonDocument.Parse(request.Body);
        Assert.Equal(webhook.EventId, envelope.RootElement.GetProperty("id").GetGuid());
        Assert.Equal(webhook.DeliveryId, envelope.RootElement.GetProperty("deliveryId").GetString());
        Assert.Equal("opened", envelope.RootElement.GetProperty("body").GetProperty("action").GetString());

        var delivery = Assert.Single(await DeliveryData.DeliveriesAsync(_database));
        Assert.Equal((DeliveryStatus.Delivered, 1, 200), (delivery.Status, delivery.Attempts, delivery.LastStatusCode));
        Assert.Equal([(1, (int?)200, (string?)null)], await DeliveryData.AttemptsAsync(_database, delivery.Id));
    }

    [Fact]
    public async Task A_failed_attempt_is_retried_on_schedule_and_the_delivery_is_dead_once_the_schedule_is_used_up()
    {
        await DeliveryData.AddSubscriptionAsync(_database, _subscriber.Url());
        await DeliveryData.StoreAndFanOutAsync(_database, _clock);
        _subscriber.Respond = _ => Task.FromResult(503);
        await using var services = Services(options => options.RetryDelays = [TimeSpan.FromSeconds(10), TimeSpan.FromMinutes(1)]);
        var executor = services.GetRequiredService<DeliveryExecutor>();

        Assert.Equal([DeliveryOutcome.Retrying], await executor.DeliverAsync(await executor.ClaimAsync(10, TestContext.Current.CancellationToken)));
        var afterFirst = Assert.Single(await DeliveryData.DeliveriesAsync(_database));
        Assert.Equal((DeliveryStatus.Pending, 1, 503), (afterFirst.Status, afterFirst.Attempts, afterFirst.LastStatusCode));
        Assert.InRange(afterFirst.AvailableAt, _clock.GetUtcNow().AddSeconds(8), _clock.GetUtcNow().AddSeconds(12));

        Assert.Empty(await executor.ClaimAsync(10, TestContext.Current.CancellationToken));
        _clock.Advance(TimeSpan.FromSeconds(12));
        Assert.Equal([DeliveryOutcome.Retrying], await executor.DeliverAsync(await executor.ClaimAsync(10, TestContext.Current.CancellationToken)));
        _clock.Advance(TimeSpan.FromMinutes(2));
        Assert.Equal([DeliveryOutcome.Dead], await executor.DeliverAsync(await executor.ClaimAsync(10, TestContext.Current.CancellationToken)));

        var dead = Assert.Single(await DeliveryData.DeliveriesAsync(_database));
        Assert.Equal((DeliveryStatus.Dead, 3), (dead.Status, dead.Attempts));
        Assert.Equal([1, 2, 3], (await DeliveryData.AttemptsAsync(_database, dead.Id)).Select(attempt => attempt.Number));
        Assert.Equal(3, _subscriber.Received.Count);
        _clock.Advance(TimeSpan.FromDays(1));
        Assert.Empty(await executor.ClaimAsync(10, TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task A_connection_error_after_a_status_code_leaves_no_stale_status_code()
    {
        await DeliveryData.AddSubscriptionAsync(_database, _subscriber.Url());
        await DeliveryData.StoreAndFanOutAsync(_database, _clock);
        await using var services = Services();
        var executor = services.GetRequiredService<DeliveryExecutor>();

        _subscriber.Respond = _ => Task.FromResult(503);
        await executor.DeliverAsync(await executor.ClaimAsync(10, TestContext.Current.CancellationToken));
        _clock.Advance(TimeSpan.FromMinutes(1));
        _subscriber.Respond = _ => Task.FromResult(TestSubscriber.Abort);
        await executor.DeliverAsync(await executor.ClaimAsync(10, TestContext.Current.CancellationToken));

        var delivery = Assert.Single(await DeliveryData.DeliveriesAsync(_database));
        Assert.Equal(2, delivery.Attempts);
        Assert.Null(delivery.LastStatusCode);
        Assert.NotNull(delivery.LastError);
    }

    [Fact]
    public async Task A_redirect_is_not_followed_and_counts_as_a_failed_attempt()
    {
        await DeliveryData.AddSubscriptionAsync(_database, _subscriber.Url());
        await DeliveryData.StoreAndFanOutAsync(_database, _clock);
        _subscriber.Respond = _ => Task.FromResult(307);
        await using var services = Services();
        var executor = services.GetRequiredService<DeliveryExecutor>();

        Assert.Equal([DeliveryOutcome.Retrying], await executor.DeliverAsync(await executor.ClaimAsync(10, TestContext.Current.CancellationToken)));

        Assert.Single(_subscriber.Received);
        Assert.Equal(307, Assert.Single(await DeliveryData.DeliveriesAsync(_database)).LastStatusCode);
    }

    [Fact]
    public async Task A_subscriber_on_a_private_address_is_never_connected_to()
    {
        await DeliveryData.AddSubscriptionAsync(_database, _subscriber.Url());
        await DeliveryData.StoreAndFanOutAsync(_database, _clock);
        await using var services = Services(options => options.AllowPrivateNetworks = false);
        var executor = services.GetRequiredService<DeliveryExecutor>();

        Assert.Equal([DeliveryOutcome.Retrying], await executor.DeliverAsync(await executor.ClaimAsync(10, TestContext.Current.CancellationToken)));

        Assert.Empty(_subscriber.Received);
        var delivery = Assert.Single(await DeliveryData.DeliveriesAsync(_database));
        Assert.Equal("The subscriber's address is not public.", delivery.LastError);
        Assert.Null(delivery.LastStatusCode);
    }

    [Fact]
    public async Task The_deliveries_of_a_subscription_that_was_deactivated_are_cancelled_without_a_request()
    {
        var subscription = await DeliveryData.AddSubscriptionAsync(_database, _subscriber.Url());
        await DeliveryData.StoreAndFanOutAsync(_database, _clock);
        await using (var deactivate = _database.CreateCommand("UPDATE subscriptions SET active = false WHERE id = $1"))
        {
            deactivate.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = subscription });
            await deactivate.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        await using var services = Services();
        var executor = services.GetRequiredService<DeliveryExecutor>();

        Assert.Equal([DeliveryOutcome.Cancelled], await executor.DeliverAsync(await executor.ClaimAsync(10, TestContext.Current.CancellationToken)));

        Assert.Empty(_subscriber.Received);
        var delivery = Assert.Single(await DeliveryData.DeliveriesAsync(_database));
        Assert.Equal((DeliveryStatus.Cancelled, 0), (delivery.Status, delivery.Attempts));
    }

    [Fact]
    public async Task During_a_rotation_both_active_secrets_sign_and_an_expired_one_does_not()
    {
        const string NewSecret = "whsec_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=";
        const string ExpiredSecret = "whsec_BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB=";
        var subscription = await DeliveryData.AddSubscriptionAsync(_database, _subscriber.Url());
        await DeliveryData.AddSecretAsync(_database, subscription, NewSecret, createdAt: DateTimeOffset.UtcNow.AddMinutes(1));
        await DeliveryData.AddSecretAsync(_database, subscription, ExpiredSecret, createdAt: DateTimeOffset.UtcNow.AddMinutes(2), expiresAt: _clock.GetUtcNow());
        await DeliveryData.StoreAndFanOutAsync(_database, _clock);
        await using var services = Services();
        var executor = services.GetRequiredService<DeliveryExecutor>();

        await executor.DeliverAsync(await executor.ClaimAsync(10, TestContext.Current.CancellationToken));

        var request = Assert.Single(_subscriber.Received);
        var keys = new[] { NewSecret, DeliveryData.Secret }.Select(secret =>
        {
            Assert.True(StandardWebhookSignature.TryDecodeSecret(secret, out var key));
            return key;
        }).ToArray();
        Assert.Equal(
            StandardWebhookSignature.Sign(request.Headers["webhook-id"], long.Parse(request.Headers["webhook-timestamp"], System.Globalization.CultureInfo.InvariantCulture), request.Body, keys),
            request.Headers["webhook-signature"]);
    }

    [Fact]
    public async Task Without_a_usable_secret_nothing_is_sent_and_the_attempt_is_retried()
    {
        await DeliveryData.AddSubscriptionAsync(_database, _subscriber.Url(), secrets: "not-a-whsec-secret");
        await DeliveryData.StoreAndFanOutAsync(_database, _clock);
        await using var services = Services();
        var executor = services.GetRequiredService<DeliveryExecutor>();

        Assert.Equal([DeliveryOutcome.Retrying], await executor.DeliverAsync(await executor.ClaimAsync(10, TestContext.Current.CancellationToken)));

        Assert.Empty(_subscriber.Received);
        Assert.Equal("The subscription has no usable signing secret.", Assert.Single(await DeliveryData.DeliveriesAsync(_database)).LastError);
    }

    [Fact]
    public async Task A_delivery_whose_webhook_is_gone_is_dead()
    {
        await DeliveryData.AddSubscriptionAsync(_database, _subscriber.Url());
        var webhook = await DeliveryData.StoreAndFanOutAsync(_database, _clock);
        await using (var delete = _database.CreateCommand("DELETE FROM webhooks WHERE id = $1"))
        {
            delete.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = webhook.EventId });
            await delete.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
        }

        await using var services = Services();
        var executor = services.GetRequiredService<DeliveryExecutor>();

        Assert.Equal([DeliveryOutcome.Dead], await executor.DeliverAsync(await executor.ClaimAsync(10, TestContext.Current.CancellationToken)));
        Assert.Empty(_subscriber.Received);
    }

    [Theory]
    [InlineData("https:///hooks")]
    [InlineData("https://user:password@example.com/hooks")]
    public async Task A_delivery_to_a_url_without_a_usable_https_host_is_dead_without_a_request(string url)
    {
        await DeliveryData.AddSubscriptionAsync(_database, url);
        await DeliveryData.StoreAndFanOutAsync(_database, _clock);
        await using var services = Services();
        var executor = services.GetRequiredService<DeliveryExecutor>();

        Assert.Equal([DeliveryOutcome.Dead], await executor.DeliverAsync(await executor.ClaimAsync(10, TestContext.Current.CancellationToken)));
        Assert.Equal("The subscription's URL is not an https URL.", Assert.Single(await DeliveryData.DeliveriesAsync(_database)).LastError);
    }

    [Fact]
    public async Task A_leased_delivery_is_taken_over_once_the_lease_runs_out_and_the_late_outcome_is_ignored()
    {
        await DeliveryData.AddSubscriptionAsync(_database, _subscriber.Url());
        await DeliveryData.StoreAndFanOutAsync(_database, _clock);
        await using var services = Services();
        var executor = services.GetRequiredService<DeliveryExecutor>();
        var options = services.GetRequiredService<Microsoft.Extensions.Options.IOptions<DeliveryOptions>>().Value;

        var stalled = await executor.ClaimAsync(10, TestContext.Current.CancellationToken);
        Assert.Single(stalled);
        Assert.Empty(await executor.ClaimAsync(10, TestContext.Current.CancellationToken));

        _clock.Advance(options.Lease + TimeSpan.FromSeconds(1));
        Assert.Equal([DeliveryOutcome.Delivered], await executor.DeliverAsync(await executor.ClaimAsync(10, TestContext.Current.CancellationToken)));
        _subscriber.Respond = _ => Task.FromResult(500);
        Assert.Equal([DeliveryOutcome.LeaseLost], await executor.DeliverAsync(stalled));

        var delivery = Assert.Single(await DeliveryData.DeliveriesAsync(_database));
        Assert.Equal((DeliveryStatus.Delivered, 1, 200), (delivery.Status, delivery.Attempts, delivery.LastStatusCode));
        Assert.Single(await DeliveryData.AttemptsAsync(_database, delivery.Id));
    }

    [Fact]
    public async Task No_more_than_the_limit_per_subscription_is_in_flight_while_other_subscriptions_go_on()
    {
        var busy = await DeliveryData.AddSubscriptionAsync(_database, _subscriber.Url("/busy"));
        var quiet = await DeliveryData.AddSubscriptionAsync(_database, _subscriber.Url("/quiet"), tenant: "globex");
        for (var i = 0; i < 6; i++)
        {
            await DeliveryData.StoreAndFanOutAsync(_database, _clock);
        }

        await DeliveryData.StoreAndFanOutAsync(_database, _clock, tenant: "globex");
        await using var services = Services(options => options.PerSubscriptionConcurrency = 4);
        var executor = services.GetRequiredService<DeliveryExecutor>();

        var first = await executor.ClaimAsync(100, TestContext.Current.CancellationToken);
        Assert.Equal(4, first.Count(delivery => delivery.SubscriptionId == busy));
        Assert.Equal(1, first.Count(delivery => delivery.SubscriptionId == quiet));
        Assert.Empty(await executor.ClaimAsync(100, TestContext.Current.CancellationToken));

        await executor.DeliverAsync([.. first.Where(delivery => delivery.SubscriptionId == busy).Take(1)]);
        Assert.Single(await executor.ClaimAsync(100, TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task A_subscription_at_its_limit_with_an_older_backlog_does_not_keep_others_waiting()
    {
        var busy = await DeliveryData.AddSubscriptionAsync(_database, _subscriber.Url("/busy"));
        var quiet = await DeliveryData.AddSubscriptionAsync(_database, _subscriber.Url("/quiet"), tenant: "globex");
        for (var i = 0; i < 30; i++)
        {
            await DeliveryData.StoreAndFanOutAsync(_database, _clock);
        }

        _clock.Advance(TimeSpan.FromSeconds(1));
        await DeliveryData.StoreAndFanOutAsync(_database, _clock, tenant: "globex");
        await using var services = Services(options => options.PerSubscriptionConcurrency = 4);
        var executor = services.GetRequiredService<DeliveryExecutor>();
        Assert.Equal(3, (await executor.ClaimAsync(3, TestContext.Current.CancellationToken)).Count(delivery => delivery.SubscriptionId == busy));

        var next = await executor.ClaimAsync(2, TestContext.Current.CancellationToken);

        Assert.Equal([busy, quiet], next.Select(delivery => delivery.SubscriptionId).Order());
    }

    private ServiceProvider Services(Action<DeliveryOptions>? configure = null)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<TimeProvider>(_clock);
        services.AddSingleton(_database);
        services.AddOptions<DeliveryOptions>().Configure(options =>
        {
            options.AllowPrivateNetworks = true;

            // Polly would wait for its retry delays on the fake clock.
            options.InnerRetries = 0;
            configure?.Invoke(options);
        });
        services.AddDelivery();
        _subscriber.Trust(services);
        return services.BuildServiceProvider();
    }
}
