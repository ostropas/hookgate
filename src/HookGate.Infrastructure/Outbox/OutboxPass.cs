namespace HookGate.Infrastructure.Outbox;

public readonly record struct OutboxPass(int Claimed, int Published, int Parked = 0)
{
    public int Retrying => Claimed - Published - Parked;

    // Published or parked rows have left the due set, so there may be more due right away. A pass whose rows all
    // failed has scheduled them for later, and the publisher waits for a wake-up instead.
    public bool MadeProgress => Published + Parked > 0;
}
