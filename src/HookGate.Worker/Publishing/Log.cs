using Confluent.Kafka;

namespace HookGate.Worker.Publishing;

internal static partial class Log
{
    [LoggerMessage(EventId = 2100, Level = LogLevel.Information, Message = "Created Kafka topic {Topic}")]
    public static partial void TopicCreated(this ILogger logger, string topic);

    [LoggerMessage(EventId = 2101, Level = LogLevel.Warning,
        Message = "Kafka topic {Topic} accepts messages up to {Limit} bytes, less than the {Required} the Worker may send; larger events will be parked")]
    public static partial void TopicMessageLimitTooSmall(this ILogger logger, string topic, int limit, int required);

    [LoggerMessage(EventId = 2104, Level = LogLevel.Warning,
        Message = "Could not read the message limit of Kafka topic {Topic}; publishing anyway")]
    public static partial void TopicMessageLimitUnknown(this ILogger logger, Exception exception, string topic);

    [LoggerMessage(EventId = 2102, Level = LogLevel.Error, Message = "Outbox pass failed; next pass in {Delay}")]
    public static partial void OutboxPassFailed(this ILogger logger, Exception exception, TimeSpan delay);

    [LoggerMessage(EventId = 2103, Level = LogLevel.Critical,
        Message = "The Kafka producer failed fatally ({Code}: {Reason}); stopping so that the Worker is restarted")]
    public static partial void ProducerFailed(this ILogger logger, ErrorCode code, string reason);
}
