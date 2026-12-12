using System.Text;
using Confluent.Kafka;
using HookGate.Core.Publishing;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace HookGate.Infrastructure.Messaging;

internal sealed class KafkaWebhookProducer : IWebhookEventProducer, IDisposable
{
    public const string TraceParentHeader = "traceparent";

    private static readonly TimeSpan FlushTimeout = TimeSpan.FromSeconds(5);

    private readonly IProducer<string, byte[]> _producer;
    private readonly string _topic;

    public KafkaWebhookProducer(IOptions<KafkaOptions> options, KafkaProducerState state, ILogger<KafkaWebhookProducer> logger)
    {
        _topic = options.Value.Topic;
        _producer = new ProducerBuilder<string, byte[]>(KafkaClients.Producer(options.Value))
            .SetLogHandler((_, message) => KafkaClients.LogTo(logger, message))
            .SetErrorHandler((_, error) =>
            {
                state.Report(error);
                KafkaClients.LogTo(logger, error);
            })
            .Build();
    }

    public async Task ProduceAsync(WebhookEvent webhookEvent, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(webhookEvent);

        var value = WebhookEnvelope.Serialize(webhookEvent);
        if (value.Length > KafkaClients.MaxMessageBytes)
        {
            throw new WebhookEventRejectedException($"The envelope has {value.Length} bytes; the limit is {KafkaClients.MaxMessageBytes}.");
        }

        var message = new Message<string, byte[]> { Key = webhookEvent.Id.ToString(), Value = value, Headers = [] };
        if (webhookEvent.TraceParent is { } traceParent)
        {
            message.Headers.Add(TraceParentHeader, Encoding.ASCII.GetBytes(traceParent));
        }

        DeliveryResult<string, byte[]> result;
        try
        {
            result = await _producer.ProduceAsync(_topic, message, cancellationToken);
        }
        catch (ProduceException<string, byte[]> exception) when (IsPermanent(exception.Error.Code))
        {
            throw new WebhookEventRejectedException(exception.Error.Reason, exception);
        }

        if (result.Status != PersistenceStatus.Persisted)
        {
            throw new InvalidOperationException($"The broker did not confirm event {webhookEvent.Id}: {result.Status}.");
        }
    }

    public void Dispose()
    {
        _producer.Flush(FlushTimeout);
        _producer.Dispose();
    }

    private static bool IsPermanent(ErrorCode code) =>
        code is ErrorCode.MsgSizeTooLarge
            or ErrorCode.InvalidMsgSize
            or ErrorCode.RecordListTooLarge
            or ErrorCode.InvalidMsg;
}
