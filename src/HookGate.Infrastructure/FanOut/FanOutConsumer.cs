using System.Diagnostics;
using System.Text;
using Confluent.Kafka;
using HookGate.Core.Publishing;
using HookGate.Infrastructure.Messaging;
using HookGate.Infrastructure.Persistence;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace HookGate.Infrastructure.FanOut;

// Turns each consumed event into one delivery per active subscription and commits the Kafka offsets only after
// those deliveries are committed in PostgreSQL. A crash in between repeats the messages, and the unique key on
// deliveries makes the repetition harmless; the other order would lose them.
public sealed class FanOutConsumer(
    IDeliveryFanOut fanOut,
    IOptions<KafkaOptions> kafkaOptions,
    IOptions<FanOutOptions> options,
    TimeProvider timeProvider,
    ILogger<FanOutConsumer> logger)
{
    private static readonly TimeSpan PollTimeout = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan MaxRetryDelay = TimeSpan.FromSeconds(30);

    // Runs until cancelled; throws a KafkaException when the consumer fails fatally.
    public async Task RunAsync(CancellationToken cancellationToken)
    {
        using var consumer = new ConsumerBuilder<Ignore, byte[]>(KafkaClients.Consumer(kafkaOptions.Value))
            .SetLogHandler((_, message) => KafkaClients.LogTo(logger, message))
            .SetErrorHandler((_, error) => KafkaClients.LogTo(logger, error))
            .Build();
        consumer.Subscribe(kafkaOptions.Value.Topic);
        try
        {
            var failures = 0;
            while (!cancellationToken.IsCancellationRequested)
            {
                var batch = Collect(consumer, cancellationToken);
                if (batch.Count == 0)
                {
                    continue;
                }

                var events = batch.Where(consumed => consumed.Event is not null).Select(consumed => consumed.Event!).ToList();
                try
                {
                    var deliveries = await fanOut.InsertAsync(events, cancellationToken);
                    failures = 0;
                    logger.FannedOut(events.Count, deliveries);
                }
                catch (Exception exception) when (exception is not OperationCanceledException)
                {
                    failures++;
                    var delay = TimeSpan.FromSeconds(Math.Min(Math.Pow(2, Math.Min(failures - 1, 10)), MaxRetryDelay.TotalSeconds));
                    logger.FanOutFailed(exception, events.Count, delay);
                    Rewind(consumer, batch);
                    await Task.Delay(delay, timeProvider, cancellationToken);
                    continue;
                }

                Commit(consumer, batch);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
        finally
        {
            try
            {
                consumer.Close();
            }
            catch (KafkaException exception) when (!exception.Error.IsFatal)
            {
                logger.FanOutCloseFailed(exception);
            }
        }
    }

    // Keeps only the position and the header of each message, so a batch costs memory by count, not by body size.
    private List<Consumed> Collect(IConsumer<Ignore, byte[]> consumer, CancellationToken cancellationToken)
    {
        var batch = new List<Consumed>();
        var first = Consume(consumer, PollTimeout);
        if (first is null)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return batch;
        }

        batch.Add(Read(first));
        var deadline = timeProvider.GetUtcNow() + options.Value.BatchWait;
        while (batch.Count < options.Value.BatchSize && !cancellationToken.IsCancellationRequested)
        {
            var remaining = deadline - timeProvider.GetUtcNow();
            if (Consume(consumer, remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero) is not { } next)
            {
                break;
            }

            batch.Add(Read(next));
        }

        return batch;
    }

    private ConsumeResult<Ignore, byte[]>? Consume(IConsumer<Ignore, byte[]> consumer, TimeSpan timeout)
    {
        try
        {
            var result = consumer.Consume(timeout);
            return result is { IsPartitionEOF: false } ? result : null;
        }
        catch (ConsumeException exception) when (!exception.Error.IsFatal)
        {
            logger.FanOutConsumeFailed(exception.Error.Code, exception.Error.Reason);
            return null;
        }
    }

    private Consumed Read(ConsumeResult<Ignore, byte[]> result)
    {
        if (!WebhookEnvelope.TryReadHeader(result.Message.Value, out var header))
        {
            // Only the Worker writes this topic, so waiting for the message to change would wait forever.
            logger.FanOutMessageSkipped(result.Topic, result.Partition.Value, result.Offset.Value);
            return new Consumed(result.TopicPartitionOffset, null);
        }

        // An unreadable trace context only loses the link to the trace; it must not stop the event.
        var traceParent = result.Message.Headers?.TryGetLastBytes(KafkaWebhookProducer.TraceParentHeader, out var bytes) == true
            && bytes.Length <= HookGateDbContext.TraceParentMaxLength
            && ActivityContext.TryParse(Encoding.ASCII.GetString(bytes), null, out _)
                ? Encoding.ASCII.GetString(bytes)
                : null;
        return new Consumed(result.TopicPartitionOffset, new FanOutEvent(header.Id, header.ReceivedAt, header.TenantId, header.Provider, traceParent));
    }

    // A partition revoked by a rebalance can't be sought; its new owner reads it from the last committed offset.
    private void Rewind(IConsumer<Ignore, byte[]> consumer, List<Consumed> batch)
    {
        foreach (var first in batch.GroupBy(consumed => consumed.Position.TopicPartition).Select(group => group.MinBy(consumed => consumed.Position.Offset.Value)!))
        {
            try
            {
                consumer.Seek(first.Position);
            }
            catch (KafkaException exception) when (!exception.Error.IsFatal)
            {
                logger.FanOutRewindFailed(exception, first.Position.Partition.Value);
            }
        }
    }

    private void Commit(IConsumer<Ignore, byte[]> consumer, List<Consumed> batch)
    {
        try
        {
            foreach (var last in batch.GroupBy(consumed => consumed.Position.TopicPartition).Select(group => group.MaxBy(consumed => consumed.Position.Offset.Value)!))
            {
                consumer.StoreOffset(new TopicPartitionOffset(last.Position.TopicPartition, last.Position.Offset + 1));
            }

            consumer.Commit();
        }
        catch (KafkaException exception) when (!exception.Error.IsFatal)
        {
            // Usually a rebalance took the partition away; its new owner fans the messages out again.
            logger.FanOutCommitFailed(exception);
        }
    }

    private sealed record Consumed(TopicPartitionOffset Position, FanOutEvent? Event);
}
