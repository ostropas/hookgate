namespace HookGate.Core.Ingestion;

public interface IWebhookStore
{
    Task<StoreOutcome> StoreAsync(IncomingWebhook webhook, CancellationToken cancellationToken);
}
