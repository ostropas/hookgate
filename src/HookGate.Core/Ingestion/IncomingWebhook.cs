namespace HookGate.Core.Ingestion;

public sealed record IncomingWebhook(
    Guid EventId,
    string TenantId,
    string Provider,
    string DeliveryId,
    DateTimeOffset ReceivedAt,
    ReadOnlyMemory<byte> Body,
    string? TraceParent = null);
