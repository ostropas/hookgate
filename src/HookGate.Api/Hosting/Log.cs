namespace HookGate.Api.Hosting;

internal static partial class Log
{
    [LoggerMessage(EventId = 1000, Level = LogLevel.Information,
        Message = "HookGate API started in {Environment}; signature tolerance {SignatureTolerance}, max body {MaxBodyBytes} bytes")]
    public static partial void ApiStarted(this ILogger logger, string environment, TimeSpan signatureTolerance, int maxBodyBytes);

    [LoggerMessage(EventId = 1001, Level = LogLevel.Information, Message = "Database migrations applied")]
    public static partial void DatabaseMigrated(this ILogger logger);

    [LoggerMessage(EventId = 1002, Level = LogLevel.Information, Message = "Created deliveries partition {Partition}")]
    public static partial void DeliveryPartitionCreated(this ILogger logger, string partition);

    [LoggerMessage(EventId = 1003, Level = LogLevel.Warning,
        Message = "Could not create deliveries partitions; new rows go to the default partition until the next attempt")]
    public static partial void DeliveryPartitionsFailed(this ILogger logger, Exception exception);
}
