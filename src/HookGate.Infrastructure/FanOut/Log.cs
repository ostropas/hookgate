using Confluent.Kafka;
using Microsoft.Extensions.Logging;

namespace HookGate.Infrastructure.FanOut;

internal static partial class Log
{
    [LoggerMessage(EventId = 3200, Level = LogLevel.Error,
        Message = "Skipped the message at {Topic} [{Partition}] @{Offset}: it is not a webhook envelope")]
    public static partial void FanOutMessageSkipped(this ILogger logger, string topic, int partition, long offset);

    [LoggerMessage(EventId = 3201, Level = LogLevel.Debug, Message = "Fanned out {Events} events into {Deliveries} deliveries")]
    public static partial void FannedOut(this ILogger logger, int events, int deliveries);

    [LoggerMessage(EventId = 3202, Level = LogLevel.Error, Message = "Could not store the deliveries of {Events} events; retrying in {Delay}")]
    public static partial void FanOutFailed(this ILogger logger, Exception exception, int events, TimeSpan delay);

    [LoggerMessage(EventId = 3203, Level = LogLevel.Warning, Message = "Could not commit offsets; the messages will be fanned out again")]
    public static partial void FanOutCommitFailed(this ILogger logger, Exception exception);

    [LoggerMessage(EventId = 3204, Level = LogLevel.Warning, Message = "Kafka consumer error {Code}: {Reason}")]
    public static partial void FanOutConsumeFailed(this ILogger logger, ErrorCode code, string reason);

    [LoggerMessage(EventId = 3205, Level = LogLevel.Warning,
        Message = "Could not rewind partition {Partition}; its new owner reads it again from the last committed offset")]
    public static partial void FanOutRewindFailed(this ILogger logger, Exception exception, int partition);

    [LoggerMessage(EventId = 3206, Level = LogLevel.Warning, Message = "The Kafka consumer did not close cleanly")]
    public static partial void FanOutCloseFailed(this ILogger logger, Exception exception);
}
