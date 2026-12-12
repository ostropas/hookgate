using System.Globalization;
using Npgsql;

namespace HookGate.Infrastructure.Persistence;

public sealed class MonthlyPartitions(NpgsqlDataSource dataSource)
{
    public async Task<IReadOnlyList<string>> EnsureAsync(
        PartitionedTable table, DateTimeOffset now, int monthsAhead, CancellationToken cancellationToken)
    {
        var utcNow = now.UtcDateTime;
        var currentMonth = new DateTimeOffset(utcNow.Year, utcNow.Month, 1, 0, 0, 0, TimeSpan.Zero);
        var created = new List<string>();

        await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        for (var offset = 0; offset <= monthsAhead; offset++)
        {
            var month = currentMonth.AddMonths(offset);
            if (await CreateIfMissingAsync(connection, table, month, cancellationToken))
            {
                created.Add(NameFor(table, month));
            }
        }

        return created;
    }

    public static string NameFor(PartitionedTable table, DateTimeOffset month) =>
        string.Create(CultureInfo.InvariantCulture, $"{table.Name}_y{month.UtcDateTime:yyyy}m{month.UtcDateTime:MM}");

    // Drops the months that ended before the cutoff, and deletes older rows that ended up in the default partition.
    public async Task<IReadOnlyList<string>> DropOlderThanAsync(
        PartitionedTable table, DateTimeOffset cutoff, int batchSize, CancellationToken cancellationToken)
    {
        var dropped = new List<string>();
        foreach (var (name, month) in await ListAsync(table, cancellationToken))
        {
            if (month.AddMonths(1) > cutoff)
            {
                continue;
            }

            await using var connection = await dataSource.OpenConnectionAsync(cancellationToken);
            await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
            await using var batch = new NpgsqlBatch(connection, transaction)
            {
                BatchCommands =
                {
                    new NpgsqlBatchCommand("SET LOCAL lock_timeout = '2s'"),
                    new NpgsqlBatchCommand($"DROP TABLE {name}"),
                },
            };
            await batch.ExecuteNonQueryAsync(cancellationToken);
            await transaction.CommitAsync(cancellationToken);
            dropped.Add(name);
        }

        int deleted;
        do
        {
            await using var delete = dataSource.CreateCommand(
                $"DELETE FROM {table.DefaultPartition} WHERE ctid IN (SELECT ctid FROM {table.DefaultPartition} WHERE {table.Column} < $1 LIMIT $2)");
            delete.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = cutoff });
            delete.Parameters.Add(new NpgsqlParameter<int> { TypedValue = batchSize });
            deleted = await delete.ExecuteNonQueryAsync(cancellationToken);
        }
        while (deleted == batchSize);

        return dropped;
    }

    private async Task<List<(string Name, DateTimeOffset Month)>> ListAsync(PartitionedTable table, CancellationToken cancellationToken)
    {
        await using var command = dataSource.CreateCommand(
            "SELECT c.relname FROM pg_inherits i JOIN pg_class c ON c.oid = i.inhrelid WHERE i.inhparent = to_regclass($1)");
        command.Parameters.Add(new NpgsqlParameter<string> { TypedValue = table.Name });
        await using var reader = await command.ExecuteReaderAsync(cancellationToken);

        var prefix = table.Name + "_y";
        var partitions = new List<(string, DateTimeOffset)>();
        while (await reader.ReadAsync(cancellationToken))
        {
            var name = reader.GetString(0);
            if (name.Length == prefix.Length + 7
                && name.StartsWith(prefix, StringComparison.Ordinal)
                && int.TryParse(name.AsSpan(prefix.Length, 4), NumberStyles.None, CultureInfo.InvariantCulture, out var year)
                && name[prefix.Length + 4] == 'm'
                && int.TryParse(name.AsSpan(prefix.Length + 5, 2), NumberStyles.None, CultureInfo.InvariantCulture, out var month)
                && month is >= 1 and <= 12)
            {
                partitions.Add((name, new DateTimeOffset(year, month, 1, 0, 0, 0, TimeSpan.Zero)));
            }
        }

        return partitions;
    }

    private static async Task<bool> CreateIfMissingAsync(
        NpgsqlConnection connection, PartitionedTable table, DateTimeOffset month, CancellationToken cancellationToken)
    {
        var name = NameFor(table, month);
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
            $"SET LOCAL lock_timeout = '2s'; LOCK TABLE {table.Name} IN SHARE ROW EXCLUSIVE MODE", connection, transaction))
        {
            await lockParent.ExecuteNonQueryAsync(cancellationToken);
        }

        if (await ExistsAsync(connection, name, cancellationToken))
        {
            return false;
        }

        // Identifiers and partition bounds cannot be parameters: they come from PartitionedTable and a date, never from input.
        var from = Literal(month);
        var to = Literal(month.AddMonths(1));
        await using var batch = new NpgsqlBatch(connection, transaction)
        {
            BatchCommands =
            {
                new NpgsqlBatchCommand($"CREATE TABLE {name} (LIKE {table.Name} INCLUDING DEFAULTS INCLUDING CONSTRAINTS)"),
                new NpgsqlBatchCommand(
                    $"WITH moved AS (DELETE FROM {table.DefaultPartition} WHERE {table.Column} >= {from} AND {table.Column} < {to} RETURNING *) "
                    + $"INSERT INTO {name} SELECT * FROM moved"),
                new NpgsqlBatchCommand($"ALTER TABLE {table.Name} ATTACH PARTITION {name} FOR VALUES FROM ({from}) TO ({to})"),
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
