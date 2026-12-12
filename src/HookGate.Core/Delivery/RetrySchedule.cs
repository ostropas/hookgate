namespace HookGate.Core.Delivery;

// The first attempt is due at once; delays[n] is the wait after the (n + 1)th failed attempt. Each delay is spread by
// up to ±jitter, so deliveries that failed together, say while a subscriber was down, don't come back together.
public sealed class RetrySchedule
{
    private readonly TimeSpan[] _delays;
    private readonly double _jitter;

    public RetrySchedule(IReadOnlyList<TimeSpan> delays, double jitter)
    {
        ArgumentNullException.ThrowIfNull(delays);
        ArgumentOutOfRangeException.ThrowIfNegative(jitter);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(jitter, 1);
        _delays = [.. delays];
        _jitter = jitter;
    }

    public int MaxAttempts => _delays.Length + 1;

    public TimeSpan Longest => _delays.Aggregate(TimeSpan.Zero, (total, delay) => total + delay) * (1 + _jitter);

    // random is in [0, 1); null means no attempt is left.
    public DateTimeOffset? NextAttemptAt(DateTimeOffset failedAt, int attemptsMade, double random)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(attemptsMade, 1);
        if (attemptsMade > _delays.Length)
        {
            return null;
        }

        var spread = 1 + (_jitter * ((2 * random) - 1));
        return failedAt + (_delays[attemptsMade - 1] * spread);
    }
}
