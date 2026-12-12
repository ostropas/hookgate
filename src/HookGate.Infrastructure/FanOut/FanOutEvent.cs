namespace HookGate.Infrastructure.FanOut;

public sealed record FanOutEvent(Guid EventId, DateTimeOffset ReceivedAt, string TenantId, string Provider, string? TraceParent);
