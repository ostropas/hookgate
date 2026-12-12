namespace HookGate.Infrastructure.Delivery;

internal sealed class SubscriberAddressRefusedException : Exception
{
    public SubscriberAddressRefusedException()
    {
    }

    public SubscriberAddressRefusedException(string message)
        : base(message)
    {
    }

    public SubscriberAddressRefusedException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}
