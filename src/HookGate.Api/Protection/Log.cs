namespace HookGate.Api.Protection;

internal static partial class Log
{
    // Debug: a flood would otherwise write a line per rejected request. Rejections are counted by ASP.NET Core's
    // rate limiting metrics.
    [LoggerMessage(EventId = 1200, Level = LogLevel.Debug, Message = "Rejected an ingestion request from {Client}: over the rate limit")]
    public static partial void IngestionRateLimited(this ILogger logger, string client);
}
