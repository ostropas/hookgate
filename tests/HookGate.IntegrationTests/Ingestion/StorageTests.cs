using System.Net;
using HookGate.IntegrationTests.Infrastructure;
using Npgsql;

namespace HookGate.IntegrationTests.Ingestion;

public sealed class StorageTests(PostgresFixture postgres) : IAsyncDisposable
{
    private const string Body = """{"action":"opened","number":7}""";

    private readonly IngestionHarness _harness = new(postgres);

    public ValueTask DisposeAsync() => _harness.DisposeAsync();

    [Fact]
    public async Task A_signed_webhook_is_stored_with_its_key_and_outbox_row_and_answered_202()
    {
        await _harness.AddSecretAsync("github", IngestionHarness.Secret);
        var deliveryId = IngestionHarness.NewDeliveryId();

        using var request = SignedRequest.GitHub(_harness.Tenant, IngestionHarness.Secret, deliveryId, Body);
        using var response = await _harness.Client.SendAsync(request, TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        Assert.Equal(1, await _harness.CountKeysAsync());

        await using var command = postgres.DataSource.CreateCommand(
            """
            SELECT deliveries.provider, deliveries.delivery_id, deliveries.received_at, deliveries.body ->> 'action',
                   uuid_extract_version(deliveries.id), outbox.created_at, outbox.published_at
            FROM deliveries
            JOIN outbox ON outbox.event_id = deliveries.id AND outbox.event_received_at = deliveries.received_at
            WHERE deliveries.tenant_id = $1
            """);
        command.Parameters.Add(new NpgsqlParameter { Value = _harness.Tenant });
        await using var reader = await command.ExecuteReaderAsync(TestContext.Current.CancellationToken);

        Assert.True(await reader.ReadAsync(TestContext.Current.CancellationToken));
        Assert.Equal("github", reader.GetString(0));
        Assert.Equal(deliveryId, reader.GetString(1));
        Assert.Equal(IngestionHarness.Now, reader.GetFieldValue<DateTimeOffset>(2));
        Assert.Equal("opened", reader.GetString(3));
        Assert.Equal(7, reader.GetInt16(4));
        Assert.Equal(IngestionHarness.Now, reader.GetFieldValue<DateTimeOffset>(5));
        Assert.True(await reader.IsDBNullAsync(6, TestContext.Current.CancellationToken));
        Assert.False(await reader.ReadAsync(TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task A_signature_over_the_bytes_as_sent_is_accepted_however_the_json_is_written()
    {
        // Spacing, escapes, a non-ASCII character and a number's notation: what parsing and writing the body again would change.
        const string AsSent = """{ "b" : 1 ,   "a":"é é\/" , "n" : 1.50e+1 }""";
        await _harness.AddSecretAsync("github", IngestionHarness.Secret);

        using var response = await SendGitHubAsync(IngestionHarness.NewDeliveryId(), AsSent);

        await using var command = postgres.DataSource.CreateCommand("SELECT body ->> 'a' FROM deliveries WHERE tenant_id = $1");
        command.Parameters.Add(new NpgsqlParameter { Value = _harness.Tenant });

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        Assert.Equal("é é/", await command.ExecuteScalarAsync(TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task A_body_larger_than_the_initial_read_buffer_is_stored_whole()
    {
        const int PadLength = 100_000;
        await _harness.AddSecretAsync("github", IngestionHarness.Secret);

        using var response = await SendGitHubAsync(IngestionHarness.NewDeliveryId(), $$"""{"pad":"{{new string('x', PadLength)}}"}""");

        await using var command = postgres.DataSource.CreateCommand("SELECT length(body ->> 'pad') FROM deliveries WHERE tenant_id = $1");
        command.Parameters.Add(new NpgsqlParameter { Value = _harness.Tenant });

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        Assert.Equal(PadLength, await command.ExecuteScalarAsync(TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task A_repeated_delivery_is_answered_200_and_not_stored_again()
    {
        await _harness.AddSecretAsync("github", IngestionHarness.Secret);
        var deliveryId = IngestionHarness.NewDeliveryId();

        using var first = await SendGitHubAsync(deliveryId, Body);
        using var retry = await SendGitHubAsync(deliveryId, Body);
        using var retryWithAnotherBody = await SendGitHubAsync(deliveryId, """{"action":"closed"}""");

        Assert.Equal(HttpStatusCode.Accepted, first.StatusCode);
        Assert.Equal(HttpStatusCode.OK, retry.StatusCode);
        Assert.Equal(HttpStatusCode.OK, retryWithAnotherBody.StatusCode);
        Assert.Equal(1, await _harness.CountKeysAsync());
        Assert.Equal(1, await _harness.CountDeliveriesAsync());
        Assert.Equal(1, await _harness.CountOutboxAsync());
    }

    [Fact]
    public async Task Concurrent_copies_of_one_delivery_are_stored_exactly_once()
    {
        const int Copies = 24;
        await _harness.AddSecretAsync("github", IngestionHarness.Secret);
        var deliveryId = IngestionHarness.NewDeliveryId();

        var responses = await Task.WhenAll(Enumerable.Range(0, Copies).Select(_ => Task.Run(() => SendGitHubAsync(deliveryId, Body))));
        var statuses = responses.Select(response => response.StatusCode).ToList();
        foreach (var response in responses)
        {
            response.Dispose();
        }

        Assert.Single(statuses, HttpStatusCode.Accepted);
        Assert.Equal(Copies - 1, statuses.Count(status => status == HttpStatusCode.OK));
        Assert.Equal(1, await _harness.CountKeysAsync());
        Assert.Equal(1, await _harness.CountDeliveriesAsync());
        Assert.Equal(1, await _harness.CountOutboxAsync());
    }

    [Fact]
    public async Task The_same_delivery_id_is_a_different_delivery_for_another_tenant_or_provider()
    {
        const string SharedId = "evt_shared_between_everyone";
        var otherTenant = IngestionHarness.NewTenant();
        await _harness.AddSecretAsync("github", IngestionHarness.Secret);
        await _harness.AddSecretAsync("stripe", IngestionHarness.Secret);
        await _harness.AddSecretAsync(otherTenant, "github", IngestionHarness.Secret);

        using var github = await SendGitHubAsync(SharedId, Body);
        using var otherTenantRequest = SignedRequest.GitHub(otherTenant, IngestionHarness.Secret, SharedId, Body);
        using var forOtherTenant = await _harness.Client.SendAsync(otherTenantRequest, TestContext.Current.CancellationToken);
        using var stripeRequest = SignedRequest.Stripe(_harness.Tenant, IngestionHarness.Secret, $$"""{"id":"{{SharedId}}"}""", IngestionHarness.Now);
        using var stripe = await _harness.Client.SendAsync(stripeRequest, TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.Accepted, github.StatusCode);
        Assert.Equal(HttpStatusCode.Accepted, forOtherTenant.StatusCode);
        Assert.Equal(HttpStatusCode.Accepted, stripe.StatusCode);
        Assert.Equal(2, await _harness.CountDeliveriesAsync());
        Assert.Equal(1, await _harness.CountDeliveriesAsync(otherTenant));
    }

    [Fact]
    public async Task A_write_that_fails_leaves_no_key_so_the_retry_is_accepted()
    {
        await _harness.AddSecretAsync("github", IngestionHarness.Secret);
        var deliveryId = IngestionHarness.NewDeliveryId();

        // Valid JSON that jsonb refuses: the key insert succeeds, the delivery insert fails, everything rolls back.
        using var refused = await SendGitHubAsync(deliveryId, """{"note":"\u0000"}""");

        Assert.Equal(HttpStatusCode.BadRequest, refused.StatusCode);
        Assert.Equal(0, await _harness.CountKeysAsync());
        Assert.Equal(0, await _harness.CountDeliveriesAsync());

        using var retry = await SendGitHubAsync(deliveryId, Body);

        Assert.Equal(HttpStatusCode.Accepted, retry.StatusCode);
        Assert.Equal(1, await _harness.CountOutboxAsync());
    }

    private async Task<HttpResponseMessage> SendGitHubAsync(string deliveryId, string body)
    {
        using var request = SignedRequest.GitHub(_harness.Tenant, IngestionHarness.Secret, deliveryId, body);
        return await _harness.Client.SendAsync(request, TestContext.Current.CancellationToken);
    }
}
