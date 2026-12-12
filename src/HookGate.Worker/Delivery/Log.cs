namespace HookGate.Worker.Delivery;

internal static partial class Log
{
    [LoggerMessage(EventId = 2300, Level = LogLevel.Error, Message = "Delivery pass failed; next pass in {Delay}")]
    public static partial void DeliveryPassFailed(this ILogger logger, Exception exception, TimeSpan delay);

    [LoggerMessage(EventId = 2301, Level = LogLevel.Error, Message = "Listening for new deliveries failed; listening again in {Delay}")]
    public static partial void DeliveryListenFailed(this ILogger logger, Exception exception, TimeSpan delay);

    [LoggerMessage(EventId = 2302, Level = LogLevel.Error, Message = "A delivery failed without recording its outcome; it is attempted again when its lease runs out")]
    public static partial void DeliveryFailedUnexpectedly(this ILogger logger, Exception? exception);
}
