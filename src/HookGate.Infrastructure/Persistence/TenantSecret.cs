namespace HookGate.Infrastructure.Persistence;

public sealed class TenantSecret
{
    public long Id { get; set; }

    public required string TenantId { get; set; }

    public required string Provider { get; set; }

    public required string Secret { get; set; }

    public DateTimeOffset CreatedAt { get; set; }

    public DateTimeOffset? ExpiresAt { get; set; }
}
