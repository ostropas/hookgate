using Confluent.Kafka;

namespace HookGate.Worker.FanOut;

internal static partial class Log
{
    [LoggerMessage(EventId = 2200, Level = LogLevel.Critical,
        Message = "The Kafka consumer failed fatally ({Code}: {Reason}); stopping so that the Worker is restarted")]
    public static partial void ConsumerFailed(this ILogger logger, ErrorCode code, string reason);
}
