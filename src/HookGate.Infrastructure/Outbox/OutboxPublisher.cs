using HookGate.Core.Publishing;
using HookGate.Infrastructure.Messaging;
using HookGate.Infrastructure.Persistence;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;
using NpgsqlTypes;

namespace HookGate.Infrastructure.Outbox;

public sealed class OutboxPublisher(
    NpgsqlDataSource dataSource,
    IWebhookEventProducer producer,
    IOptions<OutboxOptions> options,
    IOptions<KafkaOptions> kafkaOptions,
    TimeProvider timeProvider,
    ILogger<OutboxPublisher> logger)
{
    public const string NotificationChannel = "outbox";

    private static readonly TimeSpan MaxRetryDelay = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan LeaseMargin = TimeSpan.FromMinutes(1);

    // One statement, so the row locks last only as long as the claim itself. The rows that fit the byte budget
    // get a lease: they are not due again until it runs out, so no other publisher takes them meanwhile.
    private const string Claim =
        """
        WITH candidates AS (
            SELECT id, available_at, body_bytes
            FROM outbox
            WHERE published_at IS NULL AND parked_at IS NULL AND available_at <= $1
            ORDER BY available_at, id
            LIMIT $2
            FOR UPDATE SKIP LOCKED
        ),
        within_budget AS (
            SELECT id
            FROM (SELECT id, sum(body_bytes) OVER (ORDER BY available_at, id) - body_bytes AS bytes_before FROM candidates) ranked
            WHERE bytes_before < $3
        )
        UPDATE outbox
        SET available_at = $4, claim_token = $5
        FROM within_budget
        WHERE outbox.id = within_budget.id
        RETURNING outbox.id, outbox.event_id, outbox.event_received_at, outbox.traceparent, outbox.attempts
        """;

    private const string ReadWebhooks =
        """
        SELECT claimed.outbox_id, webhooks.tenant_id, webhooks.provider, webhooks.delivery_id, webhooks.body::text
        FROM unnest($1::bigint[], $2::uuid[], $3::timestamptz[]) AS claimed(outbox_id, event_id, received_at)
        JOIN webhooks ON webhooks.id = claimed.event_id AND webhooks.received_at = claimed.received_at
        """;

    private const string MarkPublished =
        "UPDATE outbox SET published_at = $1, claim_token = NULL WHERE id = ANY($2) AND claim_token = $3 RETURNING id";

    private const string RecordFailures =
        """
        UPDATE outbox
        SET attempts = outbox.attempts + 1, available_at = failed.available_at, parked_at = failed.parked_at,
            last_error = failed.error, claim_token = NULL
        FROM unnest($1::bigint[], $2::timestamptz[], $3::timestamptz[], $4::text[]) AS failed(id, available_at, parked_at, error)
        WHERE outbox.id = failed.id AND outbox.claim_token = $5
        RETURNING outbox.id
        """;

    // Waiting for the broker happens outside any transaction and isn't cut short by shutdown: once a message is
    // handed over, its outcome is recorded, so a deploy doesn't publish the batch a second time. The producer
    // gives up on its own after Kafka:MessageTimeout, and the lease outlasts that.
    public async Task<OutboxPass> PublishPendingAsync(CancellationToken cancellationToken)
    {
        var claimToken = Guid.NewGuid();
        var claimed = await ClaimAsync(claimToken, cancellationToken);
        if (claimed.Count == 0)
        {
            return new OutboxPass(0, 0);
        }

        // From here on the rows are leased to this pass: stopping now would leave them idle until the lease runs out.
        var webhooks = await ReadWebhooksAsync(claimed, CancellationToken.None);
        var outcomes = await Task.WhenAll(claimed.Select(row => PublishAsync(row, webhooks.GetValueOrDefault(row.OutboxId))));
        await RecordAsync(claimToken, outcomes);

        return new OutboxPass(
            claimed.Count,
            outcomes.Count(outcome => outcome.Error is null),
            outcomes.Count(outcome => outcome.Parked));
    }

    private async Task<List<ClaimedRow>> ClaimAsync(Guid claimToken, CancellationToken cancellationToken)
    {
        var now = timeProvider.GetUtcNow();
        await using var claim = dataSource.CreateCommand(Claim);
        claim.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = now });
        claim.Parameters.Add(new NpgsqlParameter<int> { TypedValue = options.Value.BatchSize });
        claim.Parameters.Add(new NpgsqlParameter<long> { TypedValue = options.Value.MaxBatchBytes });
        claim.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = now + kafkaOptions.Value.MessageTimeout + LeaseMargin });
        claim.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = claimToken });
        await using var reader = await claim.ExecuteReaderAsync(cancellationToken);

        var rows = new List<ClaimedRow>();
        while (await reader.ReadAsync(CancellationToken.None))
        {
            rows.Add(new ClaimedRow(
                reader.GetInt64(0),
                reader.GetGuid(1),
                reader.GetFieldValue<DateTimeOffset>(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.GetInt32(4)));
        }

        return rows;
    }

    private async Task<Dictionary<long, WebhookEvent>> ReadWebhooksAsync(List<ClaimedRow> claimed, CancellationToken cancellationToken)
    {
        await using var read = dataSource.CreateCommand(ReadWebhooks);
        read.Parameters.Add(new NpgsqlParameter<long[]> { TypedValue = [.. claimed.Select(row => row.OutboxId)] });
        read.Parameters.Add(new NpgsqlParameter<Guid[]> { TypedValue = [.. claimed.Select(row => row.EventId)] });
        read.Parameters.Add(new NpgsqlParameter<DateTimeOffset[]> { TypedValue = [.. claimed.Select(row => row.ReceivedAt)] });
        await using var reader = await read.ExecuteReaderAsync(cancellationToken);

        var byOutboxId = claimed.ToDictionary(row => row.OutboxId);
        var webhooks = new Dictionary<long, WebhookEvent>();
        while (await reader.ReadAsync(cancellationToken))
        {
            var row = byOutboxId[reader.GetInt64(0)];
            webhooks[row.OutboxId] = new WebhookEvent(
                row.EventId,
                reader.GetString(1),
                reader.GetString(2),
                reader.GetString(3),
                row.ReceivedAt,
                reader.GetString(4),
                row.TraceParent);
        }

        return webhooks;
    }

    private async Task<Outcome> PublishAsync(ClaimedRow row, WebhookEvent? webhookEvent)
    {
        var now = timeProvider.GetUtcNow();
        if (webhookEvent is null)
        {
            logger.OutboxWebhookMissing(row.OutboxId, row.EventId);
            return Outcome.Park(row, now, "The webhook is no longer stored.");
        }

        try
        {
            await producer.ProduceAsync(webhookEvent, CancellationToken.None);
            return Outcome.Published(row);
        }
        catch (WebhookEventRejectedException exception)
        {
            logger.OutboxEventParked(exception, webhookEvent.Id, webhookEvent.TenantId, webhookEvent.Provider, webhookEvent.DeliveryId);
            return Outcome.Park(row, timeProvider.GetUtcNow(), exception.Message);
        }
        catch (Exception exception)
        {
            var attempt = row.Attempts + 1;
            var nextAttempt = timeProvider.GetUtcNow() + RetryDelay(attempt);
            logger.OutboxEventNotPublished(
                exception, webhookEvent.Id, webhookEvent.TenantId, webhookEvent.Provider, webhookEvent.DeliveryId, attempt, nextAttempt);
            return Outcome.Retry(row, nextAttempt, exception.Message);
        }
    }

    private async Task RecordAsync(Guid claimToken, Outcome[] outcomes)
    {
        await using var connection = await dataSource.OpenConnectionAsync(CancellationToken.None);
        await using var transaction = await connection.BeginTransactionAsync(CancellationToken.None);
        var recorded = new HashSet<long>();

        var published = outcomes.Where(outcome => outcome.Error is null).Select(outcome => outcome.Row.OutboxId).ToArray();
        if (published.Length > 0)
        {
            await using var mark = new NpgsqlCommand(MarkPublished, connection, transaction);
            mark.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = timeProvider.GetUtcNow() });
            mark.Parameters.Add(new NpgsqlParameter<long[]> { TypedValue = published });
            mark.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = claimToken });
            await ReadIdsAsync(mark, recorded);
        }

        var failed = outcomes.Where(outcome => outcome.Error is not null).ToArray();
        if (failed.Length > 0)
        {
            await using var record = new NpgsqlCommand(RecordFailures, connection, transaction);
            record.Parameters.Add(new NpgsqlParameter<long[]> { TypedValue = [.. failed.Select(outcome => outcome.Row.OutboxId)] });
            record.Parameters.Add(new NpgsqlParameter<DateTimeOffset[]> { TypedValue = [.. failed.Select(outcome => outcome.AvailableAt)] });
            record.Parameters.Add(new NpgsqlParameter
            {
                Value = failed.Select(outcome => (object?)outcome.ParkedAt ?? DBNull.Value).ToArray(),
                NpgsqlDbType = NpgsqlDbType.Array | NpgsqlDbType.TimestampTz,
            });
            record.Parameters.Add(new NpgsqlParameter<string[]> { TypedValue = [.. failed.Select(outcome => outcome.Error!)] });
            record.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = claimToken });
            await ReadIdsAsync(record, recorded);
        }

        await transaction.CommitAsync(CancellationToken.None);

        if (recorded.Count < outcomes.Length)
        {
            logger.OutboxLeaseLost([.. outcomes.Select(outcome => outcome.Row.OutboxId).Where(id => !recorded.Contains(id))]);
        }
    }

    private static async Task ReadIdsAsync(NpgsqlCommand command, HashSet<long> ids)
    {
        await using var reader = await command.ExecuteReaderAsync(CancellationToken.None);
        while (await reader.ReadAsync(CancellationToken.None))
        {
            ids.Add(reader.GetInt64(0));
        }
    }

    private static TimeSpan RetryDelay(int attempt) =>
        TimeSpan.FromSeconds(Math.Min(Math.Pow(2, Math.Min(attempt - 1, 16)), MaxRetryDelay.TotalSeconds));

    private sealed record ClaimedRow(long OutboxId, Guid EventId, DateTimeOffset ReceivedAt, string? TraceParent, int Attempts);

    private sealed record Outcome(ClaimedRow Row, string? Error, DateTimeOffset AvailableAt, DateTimeOffset? ParkedAt)
    {
        public bool Parked => ParkedAt is not null;

        public static Outcome Published(ClaimedRow row) => new(row, null, default, null);

        public static Outcome Retry(ClaimedRow row, DateTimeOffset nextAttempt, string error) =>
            new(row, Truncate(error), nextAttempt, null);

        public static Outcome Park(ClaimedRow row, DateTimeOffset now, string error) => new(row, Truncate(error), now, now);

        private static string Truncate(string error) =>
            error.Length <= HookGateDbContext.LastErrorMaxLength ? error : error[..HookGateDbContext.LastErrorMaxLength];
    }
}
