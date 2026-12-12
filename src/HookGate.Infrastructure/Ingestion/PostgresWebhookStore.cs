using HookGate.Core.Ingestion;
using HookGate.Infrastructure.Messaging;
using Npgsql;
using NpgsqlTypes;

namespace HookGate.Infrastructure.Ingestion;

internal sealed class PostgresWebhookStore(NpgsqlDataSource dataSource) : IWebhookStore
{
    private const string InsertKey =
        """
        INSERT INTO webhook_keys (tenant_id, provider, delivery_id, received_at)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT DO NOTHING
        """;

    // The outbox row records the size of the body as jsonb prints it, which is what the publisher loads and sends.
    private const string InsertWebhookAndOutbox =
        """
        WITH stored AS (
            INSERT INTO webhooks (id, received_at, tenant_id, provider, delivery_id, body)
            VALUES ($1, $2, $3, $4, $5, $6)
            RETURNING id, received_at, octet_length(body::text) AS body_bytes
        )
        INSERT INTO outbox (event_id, event_received_at, created_at, available_at, body_bytes, traceparent)
        SELECT id, received_at, received_at, received_at, body_bytes, $7 FROM stored
        RETURNING body_bytes
        """;

    public async Task<StoreOutcome> StoreAsync(IncomingWebhook webhook, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(webhook);

        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        // A concurrent request with the same key waits here until this transaction ends: it then sees the
        // committed key and inserts nothing, or, after a rollback, inserts the key itself.
        await using (var insertKey = new NpgsqlCommand(InsertKey, connection, transaction))
        {
            insertKey.Parameters.Add(new NpgsqlParameter<string> { TypedValue = webhook.TenantId });
            insertKey.Parameters.Add(new NpgsqlParameter<string> { TypedValue = webhook.Provider });
            insertKey.Parameters.Add(new NpgsqlParameter<string> { TypedValue = webhook.DeliveryId });
            insertKey.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = webhook.ReceivedAt });

            if (await insertKey.ExecuteNonQueryAsync(cancellationToken) == 0)
            {
                return StoreOutcome.Duplicate;
            }
        }

        await using var insert = new NpgsqlCommand(InsertWebhookAndOutbox, connection, transaction);
        insert.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = webhook.EventId });
        insert.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = webhook.ReceivedAt });
        insert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = webhook.TenantId });
        insert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = webhook.Provider });
        insert.Parameters.Add(new NpgsqlParameter<string> { TypedValue = webhook.DeliveryId });
        insert.Parameters.Add(new NpgsqlParameter<ReadOnlyMemory<byte>> { TypedValue = webhook.Body, NpgsqlDbType = NpgsqlDbType.Jsonb });
        insert.Parameters.Add(new NpgsqlParameter { Value = (object?)webhook.TraceParent ?? DBNull.Value, NpgsqlDbType = NpgsqlDbType.Varchar });

        int storedBytes;
        try
        {
            storedBytes = (int)(await insert.ExecuteScalarAsync(cancellationToken))!;
        }
        catch (PostgresException exception) when (IsUnstorableJson(exception))
        {
            return StoreOutcome.BodyRejected;
        }

        // A body that prints larger than an event may carry would be accepted and then never published.
        if (storedBytes > KafkaClients.MaxBodyBytes)
        {
            await transaction.RollbackAsync(cancellationToken);
            return StoreOutcome.BodyRejected;
        }

        await transaction.CommitAsync(cancellationToken);
        return StoreOutcome.Stored;
    }

    // Well-formed JSON that jsonb still refuses: a \u0000 escape, invalid UTF-8, a number beyond numeric's range.
    private static bool IsUnstorableJson(PostgresException exception) =>
        exception.SqlState is PostgresErrorCodes.InvalidTextRepresentation
            or PostgresErrorCodes.UntranslatableCharacter
            or PostgresErrorCodes.CharacterNotInRepertoire
            or PostgresErrorCodes.NumericValueOutOfRange;
}
