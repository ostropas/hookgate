namespace HookGate.Api.Ingestion;

internal static partial class Log
{
    [LoggerMessage(EventId = 2000, Level = LogLevel.Information,
        Message = "Accepted webhook {DeliveryId} from {Provider} for tenant {Tenant} as event {EventId}")]
    public static partial void WebhookAccepted(this ILogger logger, string tenant, string provider, string deliveryId, Guid eventId);

    [LoggerMessage(EventId = 2001, Level = LogLevel.Information,
        Message = "Duplicate webhook {DeliveryId} from {Provider} for tenant {Tenant}; not stored again")]
    public static partial void WebhookDuplicate(this ILogger logger, string tenant, string provider, string deliveryId);

    [LoggerMessage(EventId = 2002, Level = LogLevel.Warning,
        Message = "Rejected webhook from {Provider} for tenant {Tenant}: {Reason}")]
    public static partial void WebhookRejected(this ILogger logger, string tenant, string provider, VerificationFailure reason);

    [LoggerMessage(EventId = 2003, Level = LogLevel.Warning,
        Message = "Webhook from {Provider} for tenant {Tenant} exceeds {MaxBodyBytes} bytes")]
    public static partial void WebhookTooLarge(this ILogger logger, string tenant, string provider, int maxBodyBytes);

    [LoggerMessage(EventId = 2004, Level = LogLevel.Warning,
        Message = "Verified webhook from {Provider} for tenant {Tenant} cannot be stored: {Reason}")]
    public static partial void WebhookUnusable(this ILogger logger, string tenant, string provider, string reason);
}
