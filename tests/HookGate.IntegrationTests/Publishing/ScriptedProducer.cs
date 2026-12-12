using System.Collections.Concurrent;
using HookGate.Core.Publishing;

namespace HookGate.IntegrationTests.Publishing;

internal sealed class ScriptedProducer(Func<WebhookEvent, CancellationToken, Task>? behaviour = null) : IWebhookEventProducer
{
    public ConcurrentQueue<Guid> Acknowledged { get; } = new();

    public async Task ProduceAsync(WebhookEvent webhookEvent, CancellationToken cancellationToken)
    {
        if (behaviour is not null)
        {
            await behaviour(webhookEvent, cancellationToken);
        }

        Acknowledged.Enqueue(webhookEvent.Id);
    }
}
