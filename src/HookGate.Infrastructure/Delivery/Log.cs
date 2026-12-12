using Microsoft.Extensions.Logging;

namespace HookGate.Infrastructure.Delivery;

internal static partial class Log
{
    [LoggerMessage(EventId = 3300, Level = LogLevel.Information,
        Message = "Delivered event {EventId} ({Tenant}, {Provider}) to subscription {SubscriptionId}: {StatusCode} after {Attempt} attempts")]
    public static partial void DeliverySucceeded(
        this ILogger logger, Guid eventId, string tenant, string provider, Guid subscriptionId, int statusCode, int attempt);

    [LoggerMessage(EventId = 3301, Level = LogLevel.Warning,
        Message = "Attempt {Attempt} to deliver event {EventId} ({Tenant}, {Provider}) to subscription {SubscriptionId} failed (status {StatusCode}, error {Error}); next attempt at {NextAttempt}")]
    public static partial void DeliveryFailed(
        this ILogger logger, int attempt, Guid eventId, string tenant, string provider, Guid subscriptionId, int? statusCode, string? error, DateTimeOffset nextAttempt);

    [LoggerMessage(EventId = 3302, Level = LogLevel.Error,
        Message = "Gave up delivering event {EventId} ({Tenant}, {Provider}) to subscription {SubscriptionId} after {Attempts} attempts (status {StatusCode}, error {Error})")]
    public static partial void DeliveryDead(
        this ILogger logger, Guid eventId, string tenant, string provider, Guid subscriptionId, int attempts, int? statusCode, string? error);

    [LoggerMessage(EventId = 3303, Level = LogLevel.Information,
        Message = "Cancelled the delivery of event {EventId} to subscription {SubscriptionId}: the subscription is no longer active")]
    public static partial void DeliveryCancelled(this ILogger logger, Guid eventId, Guid subscriptionId);

    [LoggerMessage(EventId = 3304, Level = LogLevel.Warning,
        Message = "Delivery {DeliveryId} was claimed again by another executor before this one recorded the outcome")]
    public static partial void DeliveryLeaseLost(this ILogger logger, long deliveryId);
}
