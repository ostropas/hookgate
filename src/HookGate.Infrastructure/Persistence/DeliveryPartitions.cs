using System.Globalization;
using Npgsql;

namespace HookGate.Infrastructure.Persistence;

public sealed class DeliveryPartitions(NpgsqlDataSource dataSource)
{
    public async Task<IReadOnlyList<string>> EnsureAsync(DateTimeOffset now, int monthsAhead, CancellationToken cancellationToken)
    {
        var utcNow = now.UtcDateTime;
        var currentMonth = new DateTimeOffset(utcNow.Year, utcNow.Month, 1, 0, 0, 0, TimeSpan.Zero);
        var created = new List<string>();

        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        for (var offset = 0; offset <= monthsAhead; offset++)
        {
            var month = currentMonth.AddMonths(offset);
            if (await CreateIfMissingAsync(connection, month, cancellationToken))
            {
                created.Add(NameFor(month));
            }
        }

        return created;
    }

    public static string NameFor(DateTimeOffset month) =>
        string.Create(CultureInfo.InvariantCulture, $"deliveries_y{month.UtcDateTime:yyyy}m{month.UtcDateTime:MM}");

    private static async Task<bool> CreateIfMissingAsync(NpgsqlConnection connection, DateTimeOffset month, CancellationToken cancellationToken)
    {
        var name = NameFor(month);
        if (await ExistsAsync(connection, name, cancellationToken))
        {
            return false;
        }

        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);

        // The lock blocks inserts for the few statements below and makes replicas take turns. Without it a row
        // could reach the default partition between the move and the attach, and the attach would fail.
        // The timeout applies to each lock wait, this one and the one ATTACH makes for the default partition:
        // behind a long transaction this gives up and is retried, instead of holding ingest inserts back for
        // as long as that transaction runs.
        await using (var lockParent = new NpgsqlCommand(
            "SET LOCAL lock_timeout = '2s'; LOCK TABLE deliveries IN SHARE ROW EXCLUSIVE MODE", connection, transaction))
        {
            await lockParent.ExecuteNonQueryAsync(cancellationToken);
        }

        if (await ExistsAsync(connection, name, cancellationToken))
        {
            return false;
        }

        // Identifiers and partition bounds cannot be parameters; both are formatted from a date, never from input.
        var from = Literal(month);
        var to = Literal(month.AddMonths(1));
        await using var batch = new NpgsqlBatch(connection, transaction)
        {
            BatchCommands =
            {
                new NpgsqlBatchCommand($"CREATE TABLE {name} (LIKE deliveries INCLUDING DEFAULTS INCLUDING CONSTRAINTS)"),
                new NpgsqlBatchCommand(
                    $"WITH moved AS (DELETE FROM deliveries_default WHERE received_at >= {from} AND received_at < {to} RETURNING *) "
                    + $"INSERT INTO {name} SELECT * FROM moved"),
                new NpgsqlBatchCommand($"ALTER TABLE deliveries ATTACH PARTITION {name} FOR VALUES FROM ({from}) TO ({to})"),
            },
        };
        await batch.ExecuteNonQueryAsync(cancellationToken);
        await transaction.CommitAsync(cancellationToken);
        return true;
    }

    private static async Task<bool> ExistsAsync(NpgsqlConnection connection, string name, CancellationToken cancellationToken)
    {
        await using var command = new NpgsqlCommand("SELECT to_regclass($1) IS NOT NULL", connection)
        {
            Parameters = { new NpgsqlParameter<string> { TypedValue = name } },
        };
        return (bool)(await command.ExecuteScalarAsync(cancellationToken))!;
    }

    private static string Literal(DateTimeOffset value) =>
        string.Create(CultureInfo.InvariantCulture, $"'{value.UtcDateTime:yyyy-MM-dd} 00:00:00+00'");
}
