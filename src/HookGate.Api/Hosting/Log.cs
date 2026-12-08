namespace HookGate.Api.Hosting;

/// <summary>
/// Source-generated log methods: message templates with named placeholders,
/// no string interpolation and no boxing when the level is disabled.
/// </summary>
internal static partial class Log
{
    [LoggerMessage(EventId = 1000, Level = LogLevel.Information,
        Message = "HookGate API started in {Environment}; signature tolerance {SignatureTolerance}, max body {MaxBodyBytes} bytes")]
    public static partial void ApiStarted(this ILogger logger, string environment, TimeSpan signatureTolerance, int maxBodyBytes);
}
