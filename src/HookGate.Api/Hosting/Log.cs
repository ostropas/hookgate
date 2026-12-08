namespace HookGate.Api.Hosting;

internal static partial class Log
{
    [LoggerMessage(EventId = 1000, Level = LogLevel.Information,
        Message = "HookGate API started in {Environment}; signature tolerance {SignatureTolerance}, max body {MaxBodyBytes} bytes")]
    public static partial void ApiStarted(this ILogger logger, string environment, TimeSpan signatureTolerance, int maxBodyBytes);
}
