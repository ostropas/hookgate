namespace HookGate.Core.Security;

public static class TimestampWindow
{
    public static bool Contains(DateTimeOffset now, DateTimeOffset timestamp, TimeSpan tolerance) =>
        (now - timestamp).Duration() <= tolerance;
}
