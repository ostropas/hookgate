using HookGate.Infrastructure.Persistence;
using Npgsql;
using NpgsqlTypes;

namespace HookGate.Infrastructure.FanOut;

internal sealed class PostgresDeliveryFanOut(NpgsqlDataSource dataSource, TimeProvider timeProvider) : IDeliveryFanOut
{
    // One statement for the whole batch: it is its own transaction, so the deliveries of every event in it are
    // committed together, and a message that comes again after a crash meets the unique key and inserts nothing.
    private const string Insert =
        """
        INSERT INTO deliveries (event_id, event_received_at, subscription_id, tenant_id, provider, status, attempts,
                                created_at, available_at, traceparent)
        SELECT e.event_id, e.received_at, s.id, s.tenant_id, s.provider, $6, 0, $7, $7, e.traceparent
        FROM unnest($1::uuid[], $2::timestamptz[], $3::text[], $4::text[], $5::text[])
            AS e(event_id, received_at, tenant_id, provider, traceparent)
        JOIN subscriptions s ON s.tenant_id = e.tenant_id AND s.provider = e.provider AND s.active
        ON CONFLICT (event_id, event_received_at, subscription_id) DO NOTHING
        """;

    public async Task<int> InsertAsync(IReadOnlyList<FanOutEvent> events, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(events);
        if (events.Count == 0)
        {
            return 0;
        }

        await using var command = dataSource.CreateCommand(Insert);
        command.Parameters.Add(new NpgsqlParameter<Guid[]> { TypedValue = [.. events.Select(e => e.EventId)] });
        command.Parameters.Add(new NpgsqlParameter<DateTimeOffset[]> { TypedValue = [.. events.Select(e => e.ReceivedAt)] });
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = [.. events.Select(e => e.TenantId)] });
        command.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = [.. events.Select(e => e.Provider)] });
        command.Parameters.Add(new NpgsqlParameter
        {
            Value = events.Select(e => (object?)e.TraceParent ?? DBNull.Value).ToArray(),
            NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.Text,
        });
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = DeliveryStatus.Pending });
        command.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = timeProvider.GetUtcNow() });
        return await command.ExecuteNonQueryAsync(cancellationToken);
    }
}
