using Testcontainers.PostgreSql;

[assembly: AssemblyFixture(typeof(HookGate.IntegrationTests.Infrastructure.PostgresFixture))]

namespace HookGate.IntegrationTests.Infrastructure;

public sealed class PostgresFixture : IAsyncLifetime
{
    public const string Image = "postgres:18-alpine";

    private readonly PostgreSqlContainer _container = new PostgreSqlBuilder(Image).Build();

    public string ConnectionString => _container.GetConnectionString();

    public async ValueTask InitializeAsync() => await _container.StartAsync();

    public ValueTask DisposeAsync() => _container.DisposeAsync();
}
