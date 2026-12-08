using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using HookGate.IntegrationTests.Infrastructure;

namespace HookGate.IntegrationTests.Hosting;

public sealed class HealthEndpointTests(PostgresFixture postgres)
{
    [Fact]
    public async Task Live_is_healthy()
    {
        await using var factory = new HookGateApiFactory(postgres.ConnectionString);
        using var client = factory.CreateClient();

        using var response = await client.GetAsync(new Uri("/health/live", UriKind.Relative), TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
    }

    [Fact]
    public async Task Ready_reports_postgres_healthy()
    {
        await using var factory = new HookGateApiFactory(postgres.ConnectionString);
        using var client = factory.CreateClient();

        using var response = await client.GetAsync(new Uri("/health/ready", UriKind.Relative), TestContext.Current.CancellationToken);
        var body = await response.Content.ReadFromJsonAsync<JsonElement>(TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal("Healthy", body.GetProperty("checks").GetProperty("postgres").GetProperty("status").GetString());
    }

    [Fact]
    public async Task Ready_is_unavailable_when_postgres_is_unreachable()
    {
        await using var factory = new HookGateApiFactory("Host=127.0.0.1;Port=1;Database=x;Username=x;Password=x;Timeout=1");
        using var client = factory.CreateClient();

        using var liveResponse = await client.GetAsync(new Uri("/health/live", UriKind.Relative), TestContext.Current.CancellationToken);
        using var readyResponse = await client.GetAsync(new Uri("/health/ready", UriKind.Relative), TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.OK, liveResponse.StatusCode);
        Assert.Equal(HttpStatusCode.ServiceUnavailable, readyResponse.StatusCode);
    }
}
