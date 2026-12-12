namespace HookGate.Core.Publishing;

public interface IWebhookEventProducer
{
    // Completes only once the broker has acknowledged the event; throws if it has not.
    Task ProduceAsync(WebhookEvent webhookEvent, CancellationToken cancellationToken);
}
