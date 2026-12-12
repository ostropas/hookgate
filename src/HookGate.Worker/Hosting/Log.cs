namespace HookGate.Worker.Hosting;

internal static partial class Log
{
    [LoggerMessage(EventId = 2000, Level = LogLevel.Information,
        Message = "HookGate Worker started in {Environment}; publishing to topic {Topic}")]
    public static partial void WorkerStarted(this ILogger logger, string environment, string topic);
}
