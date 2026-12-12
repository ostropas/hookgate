namespace HookGate.Infrastructure.Persistence;

public sealed class SubscriptionSecret
{
    public long Id { get; set; }

    public Guid SubscriptionId { get; set; }

    public required string Secret { get; set; }

    public DateTimeOffset CreatedAt { get; set; }

    public DateTimeOffset? ExpiresAt { get; set; }
}
