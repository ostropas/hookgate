namespace HookGate.Infrastructure.Delivery;

internal readonly record struct SubscriberResponse(int? StatusCode, string? Error, TimeSpan Duration)
{
    public bool Succeeded => StatusCode is >= 200 and < 300;
}
