namespace HookGate.Infrastructure.Persistence;

public sealed class DeliveryAttempt
{
    public long DeliveryId { get; set; }

    public DateTimeOffset EventReceivedAt { get; set; }

    public int Number { get; set; }

    public DateTimeOffset StartedAt { get; set; }

    public int DurationMs { get; set; }

    public int? StatusCode { get; set; }

    public string? Error { get; set; }
}
