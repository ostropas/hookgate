using System.Data;
using HookGate.Infrastructure.Persistence;
using Microsoft.Extensions.Options;
using Npgsql;

namespace HookGate.Infrastructure.Retention;

public sealed class RetentionJob(
    NpgsqlDataSource dataSource,
    MonthlyPartitions partitions,
    IOptions<RetentionOptions> options,
    TimeProvider timeProvider)
{
    private const string Lock = "SELECT pg_try_advisory_lock(hashtext('hookgate.retention'))";
    private const string Unlock = "SELECT pg_advisory_unlock(hashtext('hookgate.retention'))";

    private const string DeleteKeys =
        """
        DELETE FROM webhook_keys
        WHERE (tenant_id, provider, delivery_id) IN (
            SELECT tenant_id, provider, delivery_id FROM webhook_keys WHERE received_at < $1 LIMIT $2)
        """;

    // Published rows are only kept for a while to look at; a row never published goes once its webhook has gone,
    // which is when its month is dropped, not when the webhook passes the cutoff.
    private const string DeleteOutbox =
        """
        DELETE FROM outbox
        WHERE id IN (
            SELECT id FROM outbox WHERE published_at < $1
            UNION ALL
            SELECT o.id FROM outbox o
            WHERE o.published_at IS NULL AND o.event_received_at < $3
              AND NOT EXISTS (SELECT 1 FROM webhooks w WHERE w.id = o.event_id AND w.received_at = o.event_received_at)
            LIMIT $2)
        """;

    // One replica runs it at a time; the lock is held by a session, so it goes away with a crashed Worker.
    public async Task<RetentionPass> RunAsync(CancellationToken cancellationToken)
    {
        await using var lockConnection = await dataSource.OpenConnectionAsync(cancellationToken);
        await using (var takeLock = new NpgsqlCommand(Lock, lockConnection))
        {
            if (!(bool)(await takeLock.ExecuteScalarAsync(cancellationToken))!)
            {
                return new RetentionPass(false, [], 0, 0);
            }
        }

        try
        {
            var now = timeProvider.GetUtcNow();
            var settings = options.Value;
            var webhookCutoff = now - settings.Webhooks;

            var dropped = new List<string>();
            foreach (var table in PartitionedTable.All)
            {
                dropped.AddRange(await partitions.DropOlderThanAsync(table, webhookCutoff, settings.BatchSize, cancellationToken));
            }

            var keys = await DeleteInBatchesAsync(DeleteKeys, now - settings.DeduplicationKeys, null, cancellationToken);
            var outbox = await DeleteInBatchesAsync(DeleteOutbox, now - settings.PublishedOutbox, webhookCutoff, cancellationToken);
            return new RetentionPass(true, dropped, keys, outbox);
        }
        finally
        {
            // A broken connection has released the lock with its session; trying to unlock it would only replace
            // the error that broke it.
            if (lockConnection.FullState == ConnectionState.Open)
            {
                try
                {
                    await using var releaseLock = new NpgsqlCommand(Unlock, lockConnection);
                    await releaseLock.ExecuteNonQueryAsync(CancellationToken.None);
                }
                catch (NpgsqlException)
                {
                }
            }
        }
    }

    private async Task<long> DeleteInBatchesAsync(string sql, DateTimeOffset cutoff, DateTimeOffset? secondCutoff, CancellationToken cancellationToken)
    {
        var batchSize = options.Value.BatchSize;
        long total = 0;
        int deleted;
        do
        {
            await using var delete = dataSource.CreateCommand(sql);
            delete.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = cutoff });
            delete.Parameters.Add(new NpgsqlParameter<int> { TypedValue = batchSize });
            if (secondCutoff is { } second)
            {
                delete.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = second });
            }

            deleted = await delete.ExecuteNonQueryAsync(cancellationToken);
            total += deleted;
        }
        while (deleted == batchSize);

        return total;
    }
}
