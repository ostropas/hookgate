using System.Net;
using HookGate.Core.Ingestion;
using HookGate.IntegrationTests.Infrastructure;
using HookGate.IntegrationTests.Ingestion;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;

namespace HookGate.IntegrationTests.Protection;

public sealed class RateLimitTests(PostgresFixture postgres)
{
    // The test server has no connection address; this header stands in for the address a request comes from.
    private const string RemoteAddressHeader = "X-Test-Remote-Address";

    [Fact]
    public async Task A_client_over_its_rate_gets_429_with_retry_after_and_a_problem_document()
    {
        await using var api = Api(("RateLimit:PermitsPerSecond", "1"), ("RateLimit:Burst", "2"));
        using var client = api.CreateClient();

        Assert.Equal(HttpStatusCode.Unauthorized, (await PostAsync(client)).StatusCode);
        Assert.Equal(HttpStatusCode.Unauthorized, (await PostAsync(client)).StatusCode);
        using var rejected = await PostAsync(client);

        Assert.Equal(HttpStatusCode.TooManyRequests, rejected.StatusCode);
        Assert.Equal("application/problem+json", rejected.Content.Headers.ContentType?.MediaType);
        Assert.True(rejected.Headers.RetryAfter?.Delta >= TimeSpan.FromSeconds(1));
        using var health = await client.GetAsync(new Uri("/health/live", UriKind.Relative), TestContext.Current.CancellationToken);
        Assert.Equal(HttpStatusCode.OK, health.StatusCode);
    }

    [Fact]
    public async Task Behind_a_trusted_proxy_each_forwarded_client_has_its_own_bucket()
    {
        await using var api = Api(("RateLimit:PermitsPerSecond", "1"), ("RateLimit:Burst", "1"), ("ForwardedHeaders:KnownNetworks:0", "10.0.0.0/8"));
        using var client = api.CreateClient();

        Assert.Equal(HttpStatusCode.Unauthorized, (await PostAsync(client, from: "10.0.0.5", forwardedFor: "203.0.113.1")).StatusCode);
        Assert.Equal(HttpStatusCode.TooManyRequests, (await PostAsync(client, from: "10.0.0.5", forwardedFor: "203.0.113.1")).StatusCode);
        Assert.Equal(HttpStatusCode.Unauthorized, (await PostAsync(client, from: "10.0.0.5", forwardedFor: "203.0.113.2")).StatusCode);
    }

    [Fact]
    public async Task A_forwarded_address_from_an_untrusted_client_is_ignored()
    {
        await using var api = Api(("RateLimit:PermitsPerSecond", "1"), ("RateLimit:Burst", "1"), ("ForwardedHeaders:KnownNetworks:0", "10.0.0.0/8"));
        using var client = api.CreateClient();

        Assert.Equal(HttpStatusCode.Unauthorized, (await PostAsync(client, from: "192.0.2.7", forwardedFor: "203.0.113.1")).StatusCode);
        Assert.Equal(HttpStatusCode.TooManyRequests, (await PostAsync(client, from: "192.0.2.7", forwardedFor: "203.0.113.2")).StatusCode);
    }

    [Fact]
    public async Task Without_a_known_network_a_forwarded_address_is_ignored()
    {
        await using var api = Api(("RateLimit:PermitsPerSecond", "1"), ("RateLimit:Burst", "1"));
        using var client = api.CreateClient();

        Assert.Equal(HttpStatusCode.Unauthorized, (await PostAsync(client, from: "10.0.0.5", forwardedFor: "203.0.113.1")).StatusCode);
        Assert.Equal(HttpStatusCode.TooManyRequests, (await PostAsync(client, from: "10.0.0.5", forwardedFor: "203.0.113.2")).StatusCode);
    }

    [Fact]
    public async Task Ipv6_clients_in_one_64_bit_prefix_share_a_bucket()
    {
        await using var api = Api(("RateLimit:PermitsPerSecond", "1"), ("RateLimit:Burst", "1"));
        using var client = api.CreateClient();

        Assert.Equal(HttpStatusCode.Unauthorized, (await PostAsync(client, from: "2001:db8:1:2::1")).StatusCode);
        Assert.Equal(HttpStatusCode.TooManyRequests, (await PostAsync(client, from: "2001:db8:1:2:ffff::9")).StatusCode);
        Assert.Equal(HttpStatusCode.Unauthorized, (await PostAsync(client, from: "2001:db8:1:3::1")).StatusCode);
    }

    [Fact]
    public async Task A_rejected_client_that_accepts_no_json_still_gets_429()
    {
        await using var api = Api(("RateLimit:PermitsPerSecond", "1"), ("RateLimit:Burst", "1"));
        using var client = api.CreateClient();
        client.DefaultRequestHeaders.Accept.ParseAdd("text/html");

        await PostAsync(client);
        using var rejected = await PostAsync(client);

        Assert.Equal(HttpStatusCode.TooManyRequests, rejected.StatusCode);
        Assert.NotNull(rejected.Headers.RetryAfter);
    }

    [Fact]
    public async Task A_request_queued_for_a_concurrency_slot_takes_one_token()
    {
        var secrets = new HeldSecretStore();
        await using var api = Api(
            services => services.Replace(ServiceDescriptor.Singleton<ITenantSecretStore>(secrets)),
            ("RateLimit:PermitsPerSecond", "1"),
            ("RateLimit:Burst", "2"),
            ("RateLimit:ConcurrentRequests", "1"),
            ("RateLimit:QueueLimit", "1"));
        using var client = api.CreateClient();
        using var heldRequest = SignedRequest.GitHub("acme", "any-secret", Guid.NewGuid().ToString(), "{}");
        var held = client.SendAsync(heldRequest, TestContext.Current.CancellationToken);
        await secrets.Entered.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        var queued = PostAsync(client);
        await Task.Delay(TimeSpan.FromMilliseconds(200), TestContext.Current.CancellationToken);
        secrets.Release();
        using var first = await held;
        using var second = await queued;

        Assert.Equal(HttpStatusCode.Unauthorized, first.StatusCode);
        Assert.Equal(HttpStatusCode.Unauthorized, second.StatusCode);
    }

    [Fact]
    public async Task Requests_over_the_concurrency_limit_and_its_queue_get_429()
    {
        var secrets = new HeldSecretStore();
        await using var api = Api(
            services => services.Replace(ServiceDescriptor.Singleton<ITenantSecretStore>(secrets)),
            ("RateLimit:ConcurrentRequests", "1"),
            ("RateLimit:QueueLimit", "0"));
        using var client = api.CreateClient();
        using var heldRequest = SignedRequest.GitHub("acme", "any-secret", Guid.NewGuid().ToString(), "{}");
        var held = client.SendAsync(heldRequest, TestContext.Current.CancellationToken);
        await secrets.Entered.WaitAsync(TimeSpan.FromSeconds(10), TestContext.Current.CancellationToken);

        using var rejected = await PostAsync(client);
        secrets.Release();
        using var first = await held;

        Assert.Equal(HttpStatusCode.TooManyRequests, rejected.StatusCode);
        Assert.Equal(HttpStatusCode.Unauthorized, first.StatusCode);
    }

    [Theory]
    [InlineData("RateLimit:Burst", "10", "Burst")]
    [InlineData("ForwardedHeaders:KnownNetworks:0", "10.0.0.0/33", "KnownNetworks")]
    public void The_api_does_not_start_with_an_invalid_protection_setting(string key, string value, string named)
    {
        using var api = Api((key, value), ("RateLimit:PermitsPerSecond", "50"));

        var exception = Assert.ThrowsAny<OptionsValidationException>(() => api.CreateClient());

        Assert.Contains(named, exception.Message, StringComparison.Ordinal);
    }

    private HookGateApiFactory Api(params (string Key, string Value)[] settings) => Api(_ => { }, settings);

    private HookGateApiFactory Api(Action<IServiceCollection> configure, params (string Key, string Value)[] settings)
    {
        var api = new HookGateApiFactory(postgres.ConnectionString)
        {
            ConfigureServices = services =>
            {
                services.AddSingleton<IStartupFilter, RemoteAddressFromHeader>();
                configure(services);
            },
        };
        foreach (var (key, value) in settings)
        {
            api.Settings[key] = value;
        }

        return api;
    }

    private static async Task<HttpResponseMessage> PostAsync(HttpClient client, string? from = null, string? forwardedFor = null)
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, "/webhooks/github/acme") { Content = new StringContent("{}") };
        if (from is not null)
        {
            request.Headers.Add(RemoteAddressHeader, from);
        }

        if (forwardedFor is not null)
        {
            request.Headers.Add("X-Forwarded-For", forwardedFor);
        }

        return await client.SendAsync(request, TestContext.Current.CancellationToken);
    }

    private sealed class RemoteAddressFromHeader : IStartupFilter
    {
        public Action<IApplicationBuilder> Configure(Action<IApplicationBuilder> next) => app =>
        {
            app.Use((context, nextMiddleware) =>
            {
                if (IPAddress.TryParse(context.Request.Headers[RemoteAddressHeader], out var address))
                {
                    context.Connection.RemoteIpAddress = address;
                }

                return nextMiddleware(context);
            });
            next(app);
        };
    }

    // Holds the first lookup, which comes after the limiter, so its request stays in flight.
    private sealed class HeldSecretStore : ITenantSecretStore
    {
        private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Entered => _entered.Task;

        public void Release() => _release.TrySetResult();

        public async Task<IReadOnlyList<ReadOnlyMemory<byte>>> GetActiveSecretsAsync(
            string tenantId, string provider, DateTimeOffset now, CancellationToken cancellationToken)
        {
            _entered.TrySetResult();
            await _release.Task.WaitAsync(cancellationToken);
            return [];
        }
    }
}
