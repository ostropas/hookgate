using HookGate.Infrastructure.Messaging;
using HookGate.Infrastructure.Outbox;
using HookGate.Infrastructure.Persistence;
using Microsoft.Extensions.Options;
using Npgsql;

namespace HookGate.Worker.Publishing;

internal sealed class OutboxPublisherService(
    OutboxPublisher publisher,
    KafkaTopic topic,
    KafkaProducerState producerState,
    NpgsqlDataSource dataSource,
    IOptions<OutboxOptions> options,
    IHostApplicationLifetime lifetime,
    TimeProvider timeProvider,
    ILogger<OutboxPublisherService> logger) : BackgroundService
{
    private static readonly TimeSpan MaxRetryDelay = TimeSpan.FromSeconds(30);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await using var listener = new PostgresListener(dataSource, OutboxPublisher.NotificationChannel);
        var topicReady = false;
        var failures = 0;

        while (!stoppingToken.IsCancellationRequested)
        {
            if (producerState.FatalError is { } fatal)
            {
                logger.ProducerFailed(fatal.Code, fatal.Reason);
                Environment.ExitCode = 1;
                lifetime.StopApplication();
                return;
            }

            try
            {
                if (!topicReady)
                {
                    await EnsureTopicAsync(stoppingToken);
                    topicReady = true;
                }

                // Listen before reading, so an insert committed during the pass still wakes the next wait.
                await listener.ListenAsync(stoppingToken);

                OutboxPass pass;
                do
                {
                    pass = await publisher.PublishPendingAsync(stoppingToken);
                }
                while (pass.MadeProgress && !stoppingToken.IsCancellationRequested);

                failures = 0;
                await listener.WaitAsync(options.Value.PollInterval, stoppingToken);
            }
            catch (Exception exception) when (exception is not OperationCanceledException)
            {
                failures++;
                var delay = RetryDelay(failures);
                logger.OutboxPassFailed(exception, delay);
                await Task.Delay(delay, timeProvider, stoppingToken);
            }
        }
    }

    private async Task EnsureTopicAsync(CancellationToken cancellationToken)
    {
        if (await topic.CreateIfMissingAsync(cancellationToken))
        {
            logger.TopicCreated(topic.Name);
            return;
        }

        try
        {
            if (await topic.MaxMessageBytesAsync(cancellationToken) is { } limit && limit < KafkaTopic.RequiredMaxMessageBytes)
            {
                logger.TopicMessageLimitTooSmall(topic.Name, limit, KafkaTopic.RequiredMaxMessageBytes);
            }
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            logger.TopicMessageLimitUnknown(exception, topic.Name);
        }
    }

    private static TimeSpan RetryDelay(int failures) =>
        TimeSpan.FromSeconds(Math.Min(Math.Pow(2, Math.Min(failures - 1, 10)), MaxRetryDelay.TotalSeconds));
}
