using System.Text;
using HookGate.Core.Ingestion;
using HookGate.Infrastructure.FanOut;
using HookGate.Infrastructure.Ingestion;
using Npgsql;

namespace HookGate.IntegrationTests.Delivery;

internal static class DeliveryData
{
    public const string Secret = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw";

    public static async Task<Guid> AddSubscriptionAsync(
        NpgsqlDataSource database, Uri url, string tenant = "acme", string provider = "github", bool active = true, params string[] secrets) =>
        await AddSubscriptionAsync(database, url.ToString(), tenant, provider, active, secrets);

    // As stored, without the normalisation or the checks of Uri: the executor reads the column as text.
    public static async Task<Guid> AddSubscriptionAsync(
        NpgsqlDataSource database, string url, string tenant = "acme", string provider = "github", bool active = true, params string[] secrets)
    {
        await using var insert = database.CreateCommand(
            "INSERT INTO subscriptions (tenant_id, provider, url, active, created_at) VALUES ($1, $2, $3, $4, now()) RETURNING id");
        insert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = tenant });
        insert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = provider });
        insert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = url });
        insert.Parameters.Add(new NpgsqlParameter<bool> { TypedValue = active });
        var id = (Guid)(await insert.ExecuteScalarAsync())!;

        foreach (var secret in secrets.Length == 0 ? [Secret] : secrets)
        {
            await AddSecretAsync(database, id, secret, createdAt: DateTimeOffset.UtcNow);
        }

        return id;
    }

    public static async Task AddSecretAsync(NpgsqlDataSource database, Guid subscription, string secret, DateTimeOffset createdAt, DateTimeOffset? expiresAt = null)
    {
        await using var insert = database.CreateCommand(
            "INSERT INTO subscription_secrets (subscription_id, secret, created_at, expires_at) VALUES ($1, $2, $3, $4)");
        insert.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = subscription });
        insert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = secret });
        insert.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = createdAt });
        insert.Parameters.Add(new NpgsqlParameter { Value = (object?)expiresAt ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.TimestampTz });
        await insert.ExecuteNonQueryAsync();
    }

    // Stores a webhook as ingestion does and fans it out as the consumer would.
    public static async Task<IncomingWebhook> StoreAndFanOutAsync(
        NpgsqlDataSource database, TimeProvider clock, string body = """{"action":"opened"}""", string tenant = "acme", string provider = "github")
    {
        var webhook = new IncomingWebhook(
            Guid.CreateVersion7(), tenant, provider, Guid.NewGuid().ToString(), clock.GetUtcNow(), Encoding.UTF8.GetBytes(body));
        Assert.Equal(StoreOutcome.Stored, await new PostgresWebhookStore(database).StoreAsync(webhook, CancellationToken.None));
        await new PostgresDeliveryFanOut(database, clock).InsertAsync(
            [new FanOutEvent(webhook.EventId, webhook.ReceivedAt, tenant, provider, null)], CancellationToken.None);
        return webhook;
    }

    public static async Task<List<DeliveryRow>> DeliveriesAsync(NpgsqlDataSource database)
    {
        await using var read = database.CreateCommand(
            "SELECT id, event_id, subscription_id, status, attempts, available_at, last_status_code, last_error FROM deliveries ORDER BY id");
        await using var reader = await read.ExecuteReaderAsync();
        var rows = new List<DeliveryRow>();
        while (await reader.ReadAsync())
        {
            rows.Add(new DeliveryRow(
                reader.GetInt64(0),
                reader.GetGuid(1),
                reader.GetGuid(2),
                reader.GetString(3),
                reader.GetInt32(4),
                reader.GetFieldValue<DateTimeOffset>(5),
                reader.IsDBNull(6) ? null : reader.GetInt32(6),
                reader.IsDBNull(7) ? null : reader.GetString(7)));
        }

        return rows;
    }

    public static async Task<List<(int Number, int? StatusCode, string? Error)>> AttemptsAsync(NpgsqlDataSource database, long deliveryId)
    {
        await using var read = database.CreateCommand(
            "SELECT number, status_code, error FROM delivery_attempts WHERE delivery_id = $1 ORDER BY number");
        read.Parameters.Add(new NpgsqlParameter<long> { TypedValue = deliveryId });
        await using var reader = await read.ExecuteReaderAsync();
        var attempts = new List<(int, int?, string?)>();
        while (await reader.ReadAsync())
        {
            attempts.Add((reader.GetInt32(0), reader.IsDBNull(1) ? null : reader.GetInt32(1), reader.IsDBNull(2) ? null : reader.GetString(2)));
        }

        return attempts;
    }
}

internal sealed record DeliveryRow(
    long Id, Guid EventId, Guid SubscriptionId, string Status, int Attempts, DateTimeOffset AvailableAt, int? LastStatusCode, string? LastError);
