using HookGate.Infrastructure.Outbox;

namespace HookGate.UnitTests.Publishing;

public sealed class OutboxPassTests
{
    [Theory]
    [InlineData(3, 1, 0, true)]
    [InlineData(3, 0, 1, true)]
    [InlineData(3, 0, 0, false)]
    [InlineData(0, 0, 0, false)]
    public void A_pass_made_progress_when_any_row_left_the_due_set(int claimed, int published, int parked, bool progress)
    {
        Assert.Equal(progress, new OutboxPass(claimed, published, parked).MadeProgress);
    }
}
