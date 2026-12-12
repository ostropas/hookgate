namespace HookGate.Core.Publishing;

public readonly record struct WebhookEnvelopeHeader(Guid Id, string TenantId, string Provider, DateTimeOffset ReceivedAt);
