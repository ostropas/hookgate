namespace HookGate.Infrastructure.FanOut;

public interface IDeliveryFanOut
{
    // Returns the number of deliveries created; a delivery that exists already is left as it is.
    Task<int> InsertAsync(IReadOnlyList<FanOutEvent> events, CancellationToken cancellationToken);
}
