namespace HookGate.Infrastructure.Persistence;

public sealed class Subscription
{
    public Guid Id { get; set; }

    public required string TenantId { get; set; }

    public required string Provider { get; set; }

    public required string Url { get; set; }

    public bool Active { get; set; }

    public DateTimeOffset CreatedAt { get; set; }
}
