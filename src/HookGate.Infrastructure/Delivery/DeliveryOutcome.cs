namespace HookGate.Infrastructure.Delivery;

public enum DeliveryOutcome
{
    Delivered,
    Retrying,
    Dead,
    Cancelled,
    LeaseLost,
}
