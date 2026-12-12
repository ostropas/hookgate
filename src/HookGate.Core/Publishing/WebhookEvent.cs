namespace HookGate.Core.Publishing;

public sealed record WebhookEvent(
    Guid Id,
    string TenantId,
    string Provider,
    string DeliveryId,
    DateTimeOffset ReceivedAt,
    string Body,
    string? TraceParent);
