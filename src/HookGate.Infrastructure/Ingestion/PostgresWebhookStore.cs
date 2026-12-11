using HookGate.Core.Ingestion;
using Npgsql;
using NpgsqlTypes;

namespace HookGate.Infrastructure.Ingestion;

internal sealed class PostgresWebhookStore(NpgsqlDataSource dataSource) : IWebhookStore
{
    private const string InsertKey =
        """
        INSERT INTO delivery_keys (tenant_id, provider, delivery_id, received_at)
        VALUES ($1, $2, $3, $4)
        ON CONFLICT DO NOTHING
        """;

    private const string InsertDelivery =
        """
        INSERT INTO deliveries (id, received_at, tenant_id, provider, delivery_id, body)
        VALUES ($1, $2, $3, $4, $5, $6)
        """;

    private const string InsertOutbox =
        """
        INSERT INTO outbox (event_id, event_received_at, created_at)
        VALUES ($1, $2, $2)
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

        await using var batch = new NpgsqlBatch(connection, transaction)
        {
            BatchCommands =
            {
                new NpgsqlBatchCommand(InsertDelivery)
                {
                    Parameters =
                    {
                        new NpgsqlParameter<Guid> { TypedValue = webhook.EventId },
                        new NpgsqlParameter<DateTimeOffset> { TypedValue = webhook.ReceivedAt },
                        new NpgsqlParameter<string> { TypedValue = webhook.TenantId },
                        new NpgsqlParameter<string> { TypedValue = webhook.Provider },
                        new NpgsqlParameter<string> { TypedValue = webhook.DeliveryId },
                        new NpgsqlParameter<ReadOnlyMemory<byte>> { TypedValue = webhook.Body, NpgsqlDbType = NpgsqlDbType.Jsonb },
                    },
                },
                new NpgsqlBatchCommand(InsertOutbox)
                {
                    Parameters =
                    {
                        new NpgsqlParameter<Guid> { TypedValue = webhook.EventId },
                        new NpgsqlParameter<DateTimeOffset> { TypedValue = webhook.ReceivedAt },
                    },
                },
            },
        };

        try
        {
            await batch.ExecuteNonQueryAsync(cancellationToken);
        }
        catch (PostgresException exception) when (IsUnstorableJson(exception))
        {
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
