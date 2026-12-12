namespace HookGate.Infrastructure.Delivery;

public sealed record ClaimedDelivery(
    long Id,
    DateTimeOffset EventReceivedAt,
    Guid EventId,
    Guid SubscriptionId,
    string TenantId,
    string Provider,
    int Attempts,
    string? TraceParent,
    Guid ClaimToken);
