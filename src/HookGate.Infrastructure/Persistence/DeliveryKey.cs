namespace HookGate.Infrastructure.Persistence;

public sealed class DeliveryKey
{
    public required string TenantId { get; set; }

    public required string Provider { get; set; }

    public required string DeliveryId { get; set; }

    public DateTimeOffset ReceivedAt { get; set; }
}
