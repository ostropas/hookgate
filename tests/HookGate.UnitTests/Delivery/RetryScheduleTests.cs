using HookGate.Core.Delivery;

namespace HookGate.UnitTests.Delivery;

public sealed class RetryScheduleTests
{
    private static readonly DateTimeOffset FailedAt = new(2026, 12, 12, 9, 0, 0, TimeSpan.Zero);
    private static readonly RetrySchedule Schedule = new([TimeSpan.FromSeconds(5), TimeSpan.FromMinutes(5), TimeSpan.FromMinutes(30)], 0.2);

    [Fact]
    public void A_schedule_of_n_delays_allows_n_plus_one_attempts()
    {
        Assert.Equal(4, Schedule.MaxAttempts);
        Assert.Null(Schedule.NextAttemptAt(FailedAt, attemptsMade: 4, random: 0.5));
        Assert.NotNull(Schedule.NextAttemptAt(FailedAt, attemptsMade: 3, random: 0.5));
    }

    [Theory]
    [InlineData(1, 5)]
    [InlineData(2, 300)]
    [InlineData(3, 1800)]
    public void Without_spread_the_next_attempt_comes_after_the_delay_for_the_attempts_made(int attemptsMade, int seconds)
    {
        Assert.Equal(FailedAt.AddSeconds(seconds), Schedule.NextAttemptAt(FailedAt, attemptsMade, random: 0.5));
    }

    [Fact]
    public void The_spread_stays_within_the_jitter_either_way()
    {
        Assert.Equal(FailedAt.AddMinutes(4), Schedule.NextAttemptAt(FailedAt, attemptsMade: 2, random: 0));
        var latest = Schedule.NextAttemptAt(FailedAt, attemptsMade: 2, random: 0.999999)!.Value;
        Assert.InRange(latest, FailedAt.AddMinutes(5.99), FailedAt.AddMinutes(6));
    }

    [Fact]
    public void The_longest_schedule_counts_every_delay_at_its_latest()
    {
        Assert.Equal((TimeSpan.FromSeconds(5) + TimeSpan.FromMinutes(35)) * 1.2, Schedule.Longest);
    }
}
