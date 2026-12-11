using System.Net;
using System.Text;
using System.Text.Json.Nodes;
using HookGate.IntegrationTests.Infrastructure;

namespace HookGate.IntegrationTests.Ingestion;

public sealed class VerificationTests(PostgresFixture postgres) : IAsyncDisposable
{
    private const string Body = """{"id":"evt_verification","action":"opened"}""";

    private readonly IngestionHarness _harness = new(postgres);

    public ValueTask DisposeAsync() => _harness.DisposeAsync();

    [Fact]
    public async Task Every_verification_failure_gets_the_same_401()
    {
        await _harness.AddSecretAsync("github", IngestionHarness.Secret);
        await _harness.AddSecretAsync("stripe", IngestionHarness.Secret);
        var deliveryId = IngestionHarness.NewDeliveryId();

        using var unsigned = new HttpRequestMessage(HttpMethod.Post, new Uri($"/webhooks/github/{_harness.Tenant}", UriKind.Relative))
        {
            Content = new StringContent(Body, Encoding.UTF8, "application/json"),
        };
        using var unknownTenant = SignedRequest.GitHub(IngestionHarness.NewTenant(), IngestionHarness.Secret, deliveryId, Body);
        using var malformedTenant = SignedRequest.GitHub("Not_A_Tenant", IngestionHarness.Secret, deliveryId, Body);
        using var wrongSecret = SignedRequest.GitHub(_harness.Tenant, "test-secret-of-someone-else", deliveryId, Body);
        using var staleTimestamp = SignedRequest.Stripe(_harness.Tenant, IngestionHarness.Secret, Body, IngestionHarness.Now.AddMinutes(-6));

        var failures = new List<string>();
        foreach (var request in new[] { unsigned, unknownTenant, malformedTenant, wrongSecret, staleTimestamp })
        {
            using var response = await _harness.Client.SendAsync(request, TestContext.Current.CancellationToken);
            var problem = JsonNode.Parse(await response.Content.ReadAsStringAsync(TestContext.Current.CancellationToken))!.AsObject();

            Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
            Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
            Assert.True(problem.Remove("traceId"));
            failures.Add(problem.ToJsonString());
        }

        Assert.Single(failures.Distinct());
        Assert.Equal(0, await _harness.CountKeysAsync());
    }

    [Fact]
    public async Task A_bad_signature_is_answered_401_whatever_the_body_is()
    {
        await _harness.AddSecretAsync("github", IngestionHarness.Secret);

        using var request = SignedRequest.GitHub(_harness.Tenant, "test-secret-of-someone-else", deliveryId: null, "not json");
        using var response = await _harness.Client.SendAsync(request, TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
    }

    [Fact]
    public async Task Either_active_secret_is_accepted_during_rotation_until_the_old_one_expires()
    {
        await _harness.AddSecretAsync("github", IngestionHarness.OlderSecret, IngestionHarness.Now.AddDays(-30), expiresAt: IngestionHarness.Now.AddHours(1));
        await _harness.AddSecretAsync("github", IngestionHarness.Secret, IngestionHarness.Now);

        Assert.Equal(HttpStatusCode.Accepted, await SendGitHubAsync(IngestionHarness.OlderSecret));
        Assert.Equal(HttpStatusCode.Accepted, await SendGitHubAsync(IngestionHarness.Secret));

        _harness.Clock.Advance(TimeSpan.FromHours(1));

        Assert.Equal(HttpStatusCode.Unauthorized, await SendGitHubAsync(IngestionHarness.OlderSecret));
        Assert.Equal(HttpStatusCode.Accepted, await SendGitHubAsync(IngestionHarness.Secret));
    }

    [Fact]
    public async Task Only_the_two_newest_active_secrets_are_accepted()
    {
        await _harness.AddSecretAsync("github", "test-secret-oldest", IngestionHarness.Now.AddDays(-60));
        await _harness.AddSecretAsync("github", IngestionHarness.OlderSecret, IngestionHarness.Now.AddDays(-30));
        await _harness.AddSecretAsync("github", IngestionHarness.Secret, IngestionHarness.Now);

        Assert.Equal(HttpStatusCode.Unauthorized, await SendGitHubAsync("test-secret-oldest"));
        Assert.Equal(HttpStatusCode.Accepted, await SendGitHubAsync(IngestionHarness.OlderSecret));
        Assert.Equal(HttpStatusCode.Accepted, await SendGitHubAsync(IngestionHarness.Secret));
    }

    [Fact]
    public async Task A_secret_of_another_provider_or_tenant_does_not_verify()
    {
        await _harness.AddSecretAsync("stripe", IngestionHarness.Secret);
        await _harness.AddSecretAsync(IngestionHarness.NewTenant(), "github", IngestionHarness.Secret);

        Assert.Equal(HttpStatusCode.Unauthorized, await SendGitHubAsync(IngestionHarness.Secret));
    }

    [Theory]
    [InlineData(-300)]
    [InlineData(300)]
    public async Task A_stripe_timestamp_inside_the_tolerance_is_accepted(int offsetSeconds)
    {
        await _harness.AddSecretAsync("stripe", IngestionHarness.Secret);

        using var request = SignedRequest.Stripe(_harness.Tenant, IngestionHarness.Secret, Body, IngestionHarness.Now.AddSeconds(offsetSeconds));
        using var response = await _harness.Client.SendAsync(request, TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
    }

    [Theory]
    [InlineData(-301)]
    [InlineData(301)]
    public async Task A_stripe_timestamp_outside_the_tolerance_is_rejected(int offsetSeconds)
    {
        await _harness.AddSecretAsync("stripe", IngestionHarness.Secret);

        using var request = SignedRequest.Stripe(_harness.Tenant, IngestionHarness.Secret, Body, IngestionHarness.Now.AddSeconds(offsetSeconds));
        using var response = await _harness.Client.SendAsync(request, TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.Unauthorized, response.StatusCode);
        Assert.Equal(0, await _harness.CountKeysAsync());
    }

    [Fact]
    public async Task A_stripe_retry_signed_at_a_later_time_is_a_duplicate_of_the_same_event()
    {
        await _harness.AddSecretAsync("stripe", IngestionHarness.Secret);

        using var firstRequest = SignedRequest.Stripe(_harness.Tenant, IngestionHarness.Secret, Body, IngestionHarness.Now);
        using var first = await _harness.Client.SendAsync(firstRequest, TestContext.Current.CancellationToken);
        _harness.Clock.Advance(TimeSpan.FromHours(1));
        using var retryRequest = SignedRequest.Stripe(_harness.Tenant, IngestionHarness.Secret, Body, _harness.Clock.GetUtcNow());
        using var retry = await _harness.Client.SendAsync(retryRequest, TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.Accepted, first.StatusCode);
        Assert.Equal(HttpStatusCode.OK, retry.StatusCode);
        Assert.Equal(1, await _harness.CountDeliveriesAsync());
    }

    private async Task<HttpStatusCode> SendGitHubAsync(string secret)
    {
        using var request = SignedRequest.GitHub(_harness.Tenant, secret, IngestionHarness.NewDeliveryId(), Body);
        using var response = await _harness.Client.SendAsync(request, TestContext.Current.CancellationToken);
        return response.StatusCode;
    }
}
