using Testcontainers.Kafka;

[assembly: AssemblyFixture(typeof(HookGate.IntegrationTests.Infrastructure.KafkaFixture))]

namespace HookGate.IntegrationTests.Infrastructure;

public sealed class KafkaFixture : IAsyncLifetime
{
    public const string Image = "apache/kafka:4.4.0";

    private readonly KafkaContainer _container = new KafkaBuilder(Image).Build();

    public string BootstrapServers => _container.GetBootstrapAddress();

    // One broker for the assembly; every test publishes to a topic of its own.
    public static string NewTopic() => $"webhooks-{Guid.NewGuid():n}";

    public ValueTask InitializeAsync() => new(_container.StartAsync());

    public ValueTask DisposeAsync() => _container.DisposeAsync();
}
