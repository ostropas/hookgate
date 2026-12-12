namespace HookGate.Core.Publishing;

// The broker will never take this event as it is, so retrying it only holds back the others.
public sealed class WebhookEventRejectedException : Exception
{
    public WebhookEventRejectedException()
    {
    }

    public WebhookEventRejectedException(string message)
        : base(message)
    {
    }

    public WebhookEventRejectedException(string message, Exception innerException)
        : base(message, innerException)
    {
    }
}
