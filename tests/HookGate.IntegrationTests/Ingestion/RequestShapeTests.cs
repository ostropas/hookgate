using System.Net;
using System.Text;
using HookGate.IntegrationTests.Infrastructure;

namespace HookGate.IntegrationTests.Ingestion;

public sealed class RequestShapeTests(PostgresFixture postgres) : IAsyncDisposable
{
    private const int MaxBodyBytes = 1024;

    private readonly IngestionHarness _harness = new(postgres, MaxBodyBytes);

    public ValueTask DisposeAsync() => _harness.DisposeAsync();

    [Fact]
    public async Task A_body_of_exactly_the_limit_is_accepted()
    {
        await _harness.AddSecretAsync("github", IngestionHarness.Secret);

        using var response = await SendGitHubAsync(JsonOfSize(MaxBodyBytes));

        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
    }

    [Fact]
    public async Task A_declared_length_over_the_limit_is_answered_413()
    {
        await _harness.AddSecretAsync("github", IngestionHarness.Secret);

        using var response = await SendGitHubAsync(JsonOfSize(MaxBodyBytes + 1));

        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
        Assert.Equal(0, await _harness.CountKeysAsync());
    }

    [Fact]
    public async Task A_body_without_a_declared_length_is_still_cut_off_at_the_limit()
    {
        await _harness.AddSecretAsync("github", IngestionHarness.Secret);
        var bytes = Encoding.UTF8.GetBytes(JsonOfSize(MaxBodyBytes * 8));

        using var client = _harness.CreateUnbufferedClient();
        using var request = SignedRequest.GitHub(_harness.Tenant, IngestionHarness.Secret, IngestionHarness.NewDeliveryId(), new UnknownLengthContent(bytes), bytes);
        using var response = await client.SendAsync(request, TestContext.Current.CancellationToken);

        Assert.Null(request.Content!.Headers.ContentLength);
        Assert.Equal(HttpStatusCode.RequestEntityTooLarge, response.StatusCode);
        Assert.Equal(0, await _harness.CountKeysAsync());
    }

    [Theory]
    [InlineData("payload=%7B%22action%22%3A%22opened%22%7D")]
    [InlineData("""{"action":"opened" """)]
    [InlineData("")]
    public async Task A_verified_body_that_is_not_json_is_answered_400(string body)
    {
        await _harness.AddSecretAsync("github", IngestionHarness.Secret);

        using var response = await SendGitHubAsync(body);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
        Assert.Equal(0, await _harness.CountKeysAsync());
    }

    [Theory]
    [InlineData("""{"note":"\u0000"}""")]
    [InlineData("""{"amount":1e1000000}""")]
    public async Task A_verified_json_body_that_jsonb_refuses_is_answered_400(string body)
    {
        await _harness.AddSecretAsync("github", IngestionHarness.Secret);

        using var response = await SendGitHubAsync(body);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Equal(0, await _harness.CountKeysAsync());
    }

    [Fact]
    public async Task A_verified_webhook_without_a_delivery_id_is_answered_400()
    {
        await _harness.AddSecretAsync("github", IngestionHarness.Secret);
        await _harness.AddSecretAsync("stripe", IngestionHarness.Secret);

        using var githubRequest = SignedRequest.GitHub(_harness.Tenant, IngestionHarness.Secret, deliveryId: null, """{"action":"opened"}""");
        using var github = await _harness.Client.SendAsync(githubRequest, TestContext.Current.CancellationToken);
        using var stripeRequest = SignedRequest.Stripe(_harness.Tenant, IngestionHarness.Secret, """{"type":"charge.succeeded"}""", IngestionHarness.Now);
        using var stripe = await _harness.Client.SendAsync(stripeRequest, TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.BadRequest, github.StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, stripe.StatusCode);
        Assert.Equal(0, await _harness.CountKeysAsync());
    }

    [Fact]
    public async Task An_unknown_provider_is_answered_404()
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, new Uri($"/webhooks/gitlab/{_harness.Tenant}", UriKind.Relative))
        {
            Content = new StringContent("{}", Encoding.UTF8, "application/json"),
        };
        using var response = await _harness.Client.SendAsync(request, TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
    }

    private async Task<HttpResponseMessage> SendGitHubAsync(string body)
    {
        using var request = SignedRequest.GitHub(_harness.Tenant, IngestionHarness.Secret, IngestionHarness.NewDeliveryId(), body);
        return await _harness.Client.SendAsync(request, TestContext.Current.CancellationToken);
    }

    private static string JsonOfSize(int bytes)
    {
        const string Frame = """{"pad":""}""";
        return $$"""{"pad":"{{new string('x', bytes - Frame.Length)}}"}""";
    }

    private sealed class UnknownLengthContent(byte[] bytes) : HttpContent
    {
        protected override Task SerializeToStreamAsync(Stream stream, TransportContext? context) =>
            stream.WriteAsync(bytes).AsTask();

        protected override bool TryComputeLength(out long length)
        {
            length = 0;
            return false;
        }
    }
}
