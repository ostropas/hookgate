namespace HookGate.Core.Providers;

public sealed record WebhookSignature(
    ReadOnlyMemory<byte> SignedPrefix,
    IReadOnlyList<ReadOnlyMemory<byte>> Candidates,
    DateTimeOffset? Timestamp);
