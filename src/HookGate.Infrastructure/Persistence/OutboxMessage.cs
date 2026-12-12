namespace HookGate.Infrastructure.Persistence;

public sealed class OutboxMessage
{
    public long Id { get; set; }

    public Guid EventId { get; set; }

    public DateTimeOffset EventReceivedAt { get; set; }

    public DateTimeOffset CreatedAt { get; set; }

    public DateTimeOffset? PublishedAt { get; set; }

    public string? TraceParent { get; set; }

    public int BodyBytes { get; set; }

    public DateTimeOffset AvailableAt { get; set; }

    public Guid? ClaimToken { get; set; }

    public int Attempts { get; set; }

    public DateTimeOffset? ParkedAt { get; set; }

    public string? LastError { get; set; }
}
