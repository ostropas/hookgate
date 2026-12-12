namespace HookGate.Infrastructure.Persistence;

// A table partitioned by month on a timestamptz column, with a default partition for rows no month takes yet.
public sealed record PartitionedTable(string Name, string Column)
{
    public static readonly PartitionedTable Webhooks = new("webhooks", "received_at");
    public static readonly PartitionedTable Deliveries = new("deliveries", "event_received_at");
    public static readonly PartitionedTable DeliveryAttempts = new("delivery_attempts", "event_received_at");

    public static IReadOnlyList<PartitionedTable> All { get; } = [Webhooks, Deliveries, DeliveryAttempts];

    public string DefaultPartition => Name + "_default";
}
