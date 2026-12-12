using Confluent.Kafka;
using Microsoft.Extensions.Logging;

namespace HookGate.Infrastructure.Messaging;

internal static partial class Log
{
    [LoggerMessage(EventId = 3000, Message = "Kafka client {Facility}: {ClientMessage}")]
    public static partial void KafkaClientLog(this ILogger logger, LogLevel level, string facility, string clientMessage);

    [LoggerMessage(EventId = 3001, Level = LogLevel.Error, Message = "Kafka client fatal error {Code}: {Reason}")]
    public static partial void KafkaClientFatalError(this ILogger logger, ErrorCode code, string reason);

    [LoggerMessage(EventId = 3002, Level = LogLevel.Debug, Message = "Kafka client error {Code}: {Reason}")]
    public static partial void KafkaClientError(this ILogger logger, ErrorCode code, string reason);
}
