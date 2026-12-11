using HookGate.IntegrationTests.Infrastructure;
using Microsoft.Extensions.Time.Testing;
using Npgsql;

namespace HookGate.IntegrationTests.Ingestion;

internal sealed class IngestionHarness : IAsyncDisposable
{
    public static readonly DateTimeOffset Now = new(2026, 12, 11, 10, 0, 0, TimeSpan.Zero);

    // Test-only signing secrets; they exist nowhere outside these tests.
    public const string Secret = "test-secret-current";
    public const string OlderSecret = "test-secret-previous";

    private readonly HookGateApiFactory _factory;
    private readonly NpgsqlDataSource _database;

    public IngestionHarness(PostgresFixture postgres, int? maxBodyBytes = null)
    {
        _database = postgres.DataSource;
        _factory = new HookGateApiFactory(postgres.ConnectionString) { Clock = Clock };
        if (maxBodyBytes is { } limit)
        {
            _factory.Settings["Ingestion:MaxBodyBytes"] = limit.ToString(System.Globalization.CultureInfo.InvariantCulture);
        }

        Client = _factory.CreateClient();
    }

    public FakeTimeProvider Clock { get; } = new(Now);

    public HttpClient Client { get; }

    // The default client buffers request bodies so it can follow redirects, which gives every request a Content-Length.
    public HttpClient CreateUnbufferedClient() => _factory.Server.CreateClient();

    public string Tenant { get; } = NewTenant();

    public static string NewTenant() => $"t-{Guid.NewGuid():n}";

    public static string NewDeliveryId() => Guid.NewGuid().ToString();

    public Task AddSecretAsync(string provider, string secret, DateTimeOffset? createdAt = null, DateTimeOffset? expiresAt = null) =>
        AddSecretAsync(Tenant, provider, secret, createdAt, expiresAt);

    public async Task AddSecretAsync(string tenant, string provider, string secret, DateTimeOffset? createdAt = null, DateTimeOffset? expiresAt = null)
    {
        await using var command = _database.CreateCommand(
            "INSERT INTO tenant_secrets (tenant_id, provider, secret, created_at, expires_at) VALUES ($1, $2, $3, $4, $5)");
        command.Parameters.Add(new NpgsqlParameter { Value = tenant });
        command.Parameters.Add(new NpgsqlParameter { Value = provider });
        command.Parameters.Add(new NpgsqlParameter { Value = secret });
        command.Parameters.Add(new NpgsqlParameter { Value = createdAt ?? Now.AddDays(-1) });
        command.Parameters.Add(new NpgsqlParameter { Value = (object?)expiresAt ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.TimestampTz });
        await command.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }

    public Task<long> CountKeysAsync(string? tenant = null) =>
        CountAsync("SELECT count(*) FROM delivery_keys WHERE tenant_id = $1", tenant ?? Tenant);

    public Task<long> CountDeliveriesAsync(string? tenant = null) =>
        CountAsync("SELECT count(*) FROM deliveries WHERE tenant_id = $1", tenant ?? Tenant);

    public Task<long> CountOutboxAsync(string? tenant = null) =>
        CountAsync(
            """
            SELECT count(*)
            FROM outbox
            JOIN deliveries ON deliveries.id = outbox.event_id AND deliveries.received_at = outbox.event_received_at
            WHERE deliveries.tenant_id = $1
            """,
            tenant ?? Tenant);

    public async ValueTask DisposeAsync()
    {
        Client.Dispose();
        await _factory.DisposeAsync();
    }

    private async Task<long> CountAsync(string sql, string tenant)
    {
        await using var command = _database.CreateCommand(sql);
        command.Parameters.Add(new NpgsqlParameter { Value = tenant });
        return (long)(await command.ExecuteScalarAsync(TestContext.Current.CancellationToken))!;
    }
}
