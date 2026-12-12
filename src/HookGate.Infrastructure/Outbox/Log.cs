using Microsoft.Extensions.Logging;

namespace HookGate.Infrastructure.Outbox;

internal static partial class Log
{
    [LoggerMessage(EventId = 3100, Level = LogLevel.Warning,
        Message = "Could not publish event {EventId} ({Tenant}, {Provider}, delivery {DeliveryId}), attempt {Attempt}; next attempt at {NextAttempt}")]
    public static partial void OutboxEventNotPublished(
        this ILogger logger, Exception exception, Guid eventId, string tenant, string provider, string deliveryId, int attempt, DateTimeOffset nextAttempt);

    [LoggerMessage(EventId = 3101, Level = LogLevel.Error,
        Message = "Parked event {EventId} ({Tenant}, {Provider}, delivery {DeliveryId}): the broker will not take it")]
    public static partial void OutboxEventParked(
        this ILogger logger, Exception exception, Guid eventId, string tenant, string provider, string deliveryId);

    [LoggerMessage(EventId = 3102, Level = LogLevel.Error,
        Message = "Parked outbox row {OutboxId} for event {EventId}: its webhook is no longer stored")]
    public static partial void OutboxWebhookMissing(this ILogger logger, long outboxId, Guid eventId);

    [LoggerMessage(EventId = 3103, Level = LogLevel.Warning,
        Message = "Outbox rows {OutboxIds} were claimed again by another publisher before this one recorded the outcome")]
    public static partial void OutboxLeaseLost(this ILogger logger, long[] outboxIds);
}
