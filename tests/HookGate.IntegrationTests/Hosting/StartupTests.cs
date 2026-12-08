using System.Net;
using HookGate.IntegrationTests.Infrastructure;
using Microsoft.Extensions.Options;

namespace HookGate.IntegrationTests.Hosting;

public sealed class StartupTests(PostgresFixture postgres)
{
    [Fact]
    public void Startup_fails_fast_without_a_connection_string()
    {
        using var factory = new HookGateApiFactory(postgresConnectionString: "");

        var exception = Assert.ThrowsAny<OptionsValidationException>(() => factory.CreateClient());

        Assert.Contains("ConnectionString", exception.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Unknown_route_returns_problem_details()
    {
        await using var factory = new HookGateApiFactory(postgres.ConnectionString);
        using var client = factory.CreateClient();

        using var response = await client.GetAsync(new Uri("/does-not-exist", UriKind.Relative), TestContext.Current.CancellationToken);

        Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);
    }
}
