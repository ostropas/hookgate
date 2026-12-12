using HookGate.Core.Delivery;
using HookGate.Core.Publishing;
using HookGate.Infrastructure.Persistence;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Npgsql;

namespace HookGate.Infrastructure.Delivery;

// Every attempt, first or tenth, runs from a delivery row: claimed with a lease, sent outside any transaction,
// and recorded only if the lease is still this executor's.
public sealed class DeliveryExecutor
{
    public const string NotificationChannel = "deliveries";

    // Claims take turns across replicas, so each one sees the leases the previous one took and the limit per
    // subscription holds however many Workers run. A claim is one short statement, so the turns are short.
    private const string ClaimLock = "SELECT pg_advisory_xact_lock(hashtext('hookgate.deliveries.claim'))";

    // Each subscription below its limit contributes its oldest due rows, up to its free slots, through its own index,
    // so a subscription with a backlog at its limit costs one index probe instead of a walk past its whole backlog.
    // Of those, the oldest due rows are claimed.
    private const string Claim =
        """
        WITH leased AS (
            SELECT subscription_id, count(*) AS in_flight
            FROM deliveries
            WHERE status = 'pending' AND claim_token IS NOT NULL AND available_at > $1
            GROUP BY subscription_id
        ),
        due AS (
            SELECT candidate.*
            FROM subscriptions s
            LEFT JOIN leased ON leased.subscription_id = s.id
            CROSS JOIN LATERAL (
                SELECT d.id, d.event_received_at, d.available_at
                FROM deliveries d
                WHERE d.subscription_id = s.id AND d.status = 'pending' AND d.available_at <= $1
                ORDER BY d.available_at, d.id
                LIMIT $3 - coalesce(leased.in_flight, 0)
                FOR UPDATE OF d SKIP LOCKED
            ) candidate
            WHERE coalesce(leased.in_flight, 0) < $3
        ),
        chosen AS (
            SELECT id, event_received_at FROM due ORDER BY available_at, id LIMIT $2
        )
        UPDATE deliveries d
        SET available_at = $4, claim_token = $5
        FROM chosen
        WHERE d.id = chosen.id AND d.event_received_at = chosen.event_received_at
        RETURNING d.id, d.event_received_at, d.event_id, d.subscription_id, d.tenant_id, d.provider, d.attempts, d.traceparent
        """;

    private const string ReadTargets =
        """
        SELECT c.id, w.delivery_id, w.body::text, s.url, s.active,
               ARRAY(SELECT ss.secret FROM subscription_secrets ss
                     WHERE ss.subscription_id = c.subscription_id AND (ss.expires_at IS NULL OR ss.expires_at > $5)
                     ORDER BY ss.created_at DESC, ss.id DESC LIMIT 2)
        FROM unnest($1::bigint[], $2::timestamptz[], $3::uuid[], $4::uuid[]) AS c(id, event_received_at, event_id, subscription_id)
        LEFT JOIN webhooks w ON w.id = c.event_id AND w.received_at = c.event_received_at
        LEFT JOIN subscriptions s ON s.id = c.subscription_id
        """;

    private const string Record =
        """
        WITH updated AS (
            UPDATE deliveries
            SET status = $4, attempts = attempts + $5, available_at = $6, claim_token = NULL,
                last_status_code = CASE WHEN $5 = 1 THEN $7 ELSE last_status_code END, last_error = $8, completed_at = $9
            WHERE id = $1 AND event_received_at = $2 AND claim_token = $3
            RETURNING id, event_received_at, attempts
        ),
        attempt AS (
            INSERT INTO delivery_attempts (delivery_id, event_received_at, number, started_at, duration_ms, status_code, error)
            SELECT id, event_received_at, attempts, $10, $11, $7, $8 FROM updated WHERE $5 = 1
        )
        SELECT count(*) FROM updated
        """;

    private const string NextDue =
        "SELECT min(available_at) FROM deliveries WHERE status = 'pending' AND available_at > $1";

    private readonly NpgsqlDataSource _dataSource;
    private readonly SubscriberClient _client;
    private readonly DeliveryOptions _options;
    private readonly RetrySchedule _schedule;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<DeliveryExecutor> _logger;

    internal DeliveryExecutor(
        NpgsqlDataSource dataSource,
        SubscriberClient client,
        IOptions<DeliveryOptions> options,
        TimeProvider timeProvider,
        ILogger<DeliveryExecutor> logger)
    {
        _dataSource = dataSource;
        _client = client;
        _options = options.Value;
        _schedule = new RetrySchedule(_options.Schedule, _options.RetryJitter);
        _timeProvider = timeProvider;
        _logger = logger;
    }

    public async Task<IReadOnlyList<ClaimedDelivery>> ClaimAsync(int limit, CancellationToken cancellationToken)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(limit, 1);

        var now = _timeProvider.GetUtcNow();
        var token = Guid.NewGuid();
        await using var connection = await _dataSource.OpenConnectionAsync(cancellationToken);
        await using var transaction = await connection.BeginTransactionAsync(cancellationToken);
        await using (var claimLock = new NpgsqlCommand(ClaimLock, connection, transaction))
        {
            await claimLock.ExecuteNonQueryAsync(cancellationToken);
        }

        await using var claim = new NpgsqlCommand(Claim, connection, transaction);
        claim.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = now });
        claim.Parameters.Add(new NpgsqlParameter<int> { TypedValue = limit });
        claim.Parameters.Add(new NpgsqlParameter<int> { TypedValue = _options.PerSubscriptionConcurrency });
        claim.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = now + _options.Lease });
        claim.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = token });

        var claimed = new List<ClaimedDelivery>();
        await using (var reader = await claim.ExecuteReaderAsync(cancellationToken))
        {
            while (await reader.ReadAsync(cancellationToken))
            {
                claimed.Add(new ClaimedDelivery(
                    reader.GetInt64(0),
                    reader.GetFieldValue<DateTimeOffset>(1),
                    reader.GetGuid(2),
                    reader.GetGuid(3),
                    reader.GetString(4),
                    reader.GetString(5),
                    reader.GetInt32(6),
                    reader.IsDBNull(7) ? null : reader.GetString(7),
                    token));
            }
        }

        await transaction.CommitAsync(cancellationToken);
        return claimed;
    }

    // Everything after the claim ignores shutdown: the rows are leased to this executor, and stopping half way
    // would leave them idle until the lease runs out.
    public async Task<IReadOnlyList<DeliveryOutcome>> DeliverAsync(IReadOnlyList<ClaimedDelivery> claimed) =>
        await Task.WhenAll(await StartAsync(claimed));

    // One task per delivery, so a slow subscriber holds only its own slot.
    public async Task<IReadOnlyList<Task<DeliveryOutcome>>> StartAsync(IReadOnlyList<ClaimedDelivery> claimed)
    {
        ArgumentNullException.ThrowIfNull(claimed);
        if (claimed.Count == 0)
        {
            return [];
        }

        var targets = await ReadTargetsAsync(claimed);
        return [.. claimed.Select(delivery => Task.Run(() => DeliverAsync(delivery, targets[delivery.Id])))];
    }

    public async Task<DateTimeOffset?> NextDueAsync(CancellationToken cancellationToken)
    {
        await using var command = _dataSource.CreateCommand(NextDue);
        command.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = _timeProvider.GetUtcNow() });
        return await command.ExecuteScalarAsync(cancellationToken) is DateTimeOffset next ? next : null;
    }

    private async Task<Dictionary<long, Target>> ReadTargetsAsync(IReadOnlyList<ClaimedDelivery> claimed)
    {
        await using var read = _dataSource.CreateCommand(ReadTargets);
        read.Parameters.Add(new NpgsqlParameter<long[]> { TypedValue = [.. claimed.Select(d => d.Id)] });
        read.Parameters.Add(new NpgsqlParameter<DateTimeOffset[]> { TypedValue = [.. claimed.Select(d => d.EventReceivedAt)] });
        read.Parameters.Add(new NpgsqlParameter<Guid[]> { TypedValue = [.. claimed.Select(d => d.EventId)] });
        read.Parameters.Add(new NpgsqlParameter<Guid[]> { TypedValue = [.. claimed.Select(d => d.SubscriptionId)] });
        read.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = _timeProvider.GetUtcNow() });
        await using var reader = await read.ExecuteReaderAsync(CancellationToken.None);

        var targets = new Dictionary<long, Target>();
        while (await reader.ReadAsync(CancellationToken.None))
        {
            targets[reader.GetInt64(0)] = new Target(
                reader.IsDBNull(1) ? null : reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                !reader.IsDBNull(4) && reader.GetBoolean(4),
                reader.GetFieldValue<string[]>(5));
        }

        return targets;
    }

    private async Task<DeliveryOutcome> DeliverAsync(ClaimedDelivery delivery, Target target)
    {
        if (!target.Active)
        {
            _logger.DeliveryCancelled(delivery.EventId, delivery.SubscriptionId);
            return await RecordAsync(delivery, DeliveryStatus.Cancelled, attempted: false, response: null, error: "The subscription is no longer active.");
        }

        if (target.DeliveryId is null || target.Body is null)
        {
            return await RecordAsync(delivery, DeliveryStatus.Dead, attempted: false, response: null, error: "The webhook is no longer stored.");
        }

        if (!Uri.TryCreate(target.Url, UriKind.Absolute, out var url) || url.Scheme != Uri.UriSchemeHttps || url.UserInfo.Length > 0
            || url.Host.Length == 0)
        {
            return await RecordAsync(delivery, DeliveryStatus.Dead, attempted: false, response: null, error: "The subscription's URL is not an https URL.");
        }

        var keys = new List<byte[]>(StandardWebhookSignature.MaxSecrets);
        foreach (var secret in target.Secrets)
        {
            if (StandardWebhookSignature.TryDecodeSecret(secret, out var key))
            {
                keys.Add(key);
            }
        }

        SubscriberResponse response;
        if (keys.Count == 0)
        {
            // Nothing is sent unsigned; the subscription may get a secret before the next attempt.
            response = new SubscriberResponse(null, "The subscription has no usable signing secret.", TimeSpan.Zero);
        }
        else
        {
            var envelope = WebhookEnvelope.Serialize(new WebhookEvent(
                delivery.EventId, delivery.TenantId, delivery.Provider, target.DeliveryId, delivery.EventReceivedAt, target.Body, delivery.TraceParent));
            response = await _client.SendAsync(url, delivery.EventId.ToString(), envelope, keys);
        }

        var attempt = delivery.Attempts + 1;
        if (response.Succeeded)
        {
            _logger.DeliverySucceeded(delivery.EventId, delivery.TenantId, delivery.Provider, delivery.SubscriptionId, response.StatusCode!.Value, attempt);
            return await RecordAsync(delivery, DeliveryStatus.Delivered, attempted: true, response, error: null);
        }

        var error = response.Error ?? "The subscriber answered with a status other than 2xx.";
        if (_schedule.NextAttemptAt(_timeProvider.GetUtcNow(), attempt, Random.Shared.NextDouble()) is { } next)
        {
            _logger.DeliveryFailed(attempt, delivery.EventId, delivery.TenantId, delivery.Provider, delivery.SubscriptionId, response.StatusCode, response.Error, next);
            return await RecordAsync(delivery, DeliveryStatus.Pending, attempted: true, response, error, next);
        }

        _logger.DeliveryDead(delivery.EventId, delivery.TenantId, delivery.Provider, delivery.SubscriptionId, attempt, response.StatusCode, response.Error);
        return await RecordAsync(delivery, DeliveryStatus.Dead, attempted: true, response, error);
    }

    private async Task<DeliveryOutcome> RecordAsync(
        ClaimedDelivery delivery, string status, bool attempted, SubscriberResponse? response, string? error, DateTimeOffset? nextAttempt = null)
    {
        var now = _timeProvider.GetUtcNow();
        var duration = response?.Duration ?? TimeSpan.Zero;
        await using var record = _dataSource.CreateCommand(Record);
        record.Parameters.Add(new NpgsqlParameter<long> { TypedValue = delivery.Id });
        record.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = delivery.EventReceivedAt });
        record.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = delivery.ClaimToken });
        record.Parameters.Add(new NpgsqlParameter<string> { TypedValue = status });
        record.Parameters.Add(new NpgsqlParameter<int> { TypedValue = attempted ? 1 : 0 });
        record.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = nextAttempt ?? now });
        record.Parameters.Add(new NpgsqlParameter { Value = (object?)response?.StatusCode ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Integer });
        record.Parameters.Add(new NpgsqlParameter { Value = (object?)Truncate(error) ?? DBNull.Value, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.Varchar });
        record.Parameters.Add(new NpgsqlParameter { Value = status == DeliveryStatus.Pending ? DBNull.Value : now, NpgsqlDbType = NpgsqlTypes.NpgsqlDbType.TimestampTz });
        record.Parameters.Add(new NpgsqlParameter<DateTimeOffset> { TypedValue = now - duration });
        record.Parameters.Add(new NpgsqlParameter<int> { TypedValue = (int)Math.Min(duration.TotalMilliseconds, int.MaxValue) });

        if ((long)(await record.ExecuteScalarAsync(CancellationToken.None))! == 0)
        {
            _logger.DeliveryLeaseLost(delivery.Id);
            return DeliveryOutcome.LeaseLost;
        }

        return status switch
        {
            DeliveryStatus.Delivered => DeliveryOutcome.Delivered,
            DeliveryStatus.Pending => DeliveryOutcome.Retrying,
            DeliveryStatus.Cancelled => DeliveryOutcome.Cancelled,
            _ => DeliveryOutcome.Dead,
        };
    }

    private static string? Truncate(string? error) =>
        error is null || error.Length <= HookGateDbContext.LastErrorMaxLength ? error : error[..HookGateDbContext.LastErrorMaxLength];

    private sealed record Target(string? DeliveryId, string? Body, string? Url, bool Active, string[] Secrets);
}
