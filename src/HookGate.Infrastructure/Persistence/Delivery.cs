namespace HookGate.Infrastructure.Persistence;

public sealed class Delivery
{
    public long Id { get; set; }

    public Guid EventId { get; set; }

    public DateTimeOffset EventReceivedAt { get; set; }

    public Guid SubscriptionId { get; set; }

    public required string TenantId { get; set; }

    public required string Provider { get; set; }

    public required string Status { get; set; }

    public int Attempts { get; set; }

    public DateTimeOffset CreatedAt { get; set; }

    public DateTimeOffset AvailableAt { get; set; }

    public Guid? ClaimToken { get; set; }

    public int? LastStatusCode { get; set; }

    public string? LastError { get; set; }

    public DateTimeOffset? CompletedAt { get; set; }

    public string? TraceParent { get; set; }
}
