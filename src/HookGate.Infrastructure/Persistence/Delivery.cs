namespace HookGate.Infrastructure.Persistence;

public sealed class Delivery
{
    public Guid Id { get; set; }

    public DateTimeOffset ReceivedAt { get; set; }

    public required string TenantId { get; set; }

    public required string Provider { get; set; }

    public required string DeliveryId { get; set; }

    public required string Body { get; set; }
}
