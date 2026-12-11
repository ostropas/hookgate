using HookGate.Core.Security;

namespace HookGate.UnitTests.Security;

public sealed class TimestampWindowTests
{
    private static readonly DateTimeOffset Now = new(2026, 12, 11, 10, 0, 0, TimeSpan.Zero);
    private static readonly TimeSpan Tolerance = TimeSpan.FromMinutes(5);

    [Theory]
    [InlineData(0)]
    [InlineData(-300)]
    [InlineData(300)]
    public void Timestamp_within_the_tolerance_in_either_direction_is_accepted(int offsetSeconds)
    {
        Assert.True(TimestampWindow.Contains(Now, Now.AddSeconds(offsetSeconds), Tolerance));
    }

    [Theory]
    [InlineData(-301)]
    [InlineData(301)]
    [InlineData(-86400)]
    public void Timestamp_outside_the_tolerance_is_rejected(int offsetSeconds)
    {
        Assert.False(TimestampWindow.Contains(Now, Now.AddSeconds(offsetSeconds), Tolerance));
    }
}
