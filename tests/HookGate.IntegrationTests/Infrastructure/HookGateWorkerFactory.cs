extern alias worker;

using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;

namespace HookGate.IntegrationTests.Infrastructure;

public sealed class HookGateWorkerFactory(string postgresConnectionString, string kafkaBootstrapServers)
    : WebApplicationFactory<worker::Program>
{
    public Dictionary<string, string> Settings { get; } = [];

    protected override void ConfigureWebHost(IWebHostBuilder builder)
    {
        builder.UseEnvironment("Testing");
        builder.UseSetting("ConnectionStrings:Postgres", postgresConnectionString);
        builder.UseSetting("Kafka:BootstrapServers", kafkaBootstrapServers);
        foreach (var (key, value) in Settings)
        {
            builder.UseSetting(key, value);
        }
    }
}
