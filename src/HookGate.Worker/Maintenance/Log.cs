namespace HookGate.Worker.Maintenance;

internal static partial class Log
{
    [LoggerMessage(EventId = 2400, Level = LogLevel.Information, Message = "Created partition {Partition}")]
    public static partial void PartitionCreated(this ILogger logger, string partition);

    [LoggerMessage(EventId = 2401, Level = LogLevel.Information,
        Message = "Retention dropped {Partitions} partitions and deleted {Keys} deduplication keys and {OutboxRows} outbox rows")]
    public static partial void RetentionRan(this ILogger logger, int partitions, long keys, long outboxRows);

    [LoggerMessage(EventId = 2402, Level = LogLevel.Error, Message = "Maintenance failed; next run in {Delay}")]
    public static partial void MaintenanceFailed(this ILogger logger, Exception exception, TimeSpan delay);
}
