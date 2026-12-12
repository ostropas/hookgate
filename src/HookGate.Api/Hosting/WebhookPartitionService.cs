using HookGate.Infrastructure.Persistence;

namespace HookGate.Api.Hosting;

internal sealed class WebhookPartitionService(
    MonthlyPartitions partitions,
    TimeProvider timeProvider,
    ILogger<WebhookPartitionService> logger) : BackgroundService
{
    private const int MonthsAhead = 1;

    private static readonly TimeSpan Interval = TimeSpan.FromHours(6);
    private static readonly TimeSpan RetryDelay = TimeSpan.FromMinutes(1);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            var delay = Interval;
            try
            {
                foreach (var partition in await partitions.EnsureAsync(PartitionedTable.Webhooks, timeProvider.GetUtcNow(), MonthsAhead, stoppingToken))
                {
                    logger.WebhookPartitionCreated(partition);
                }
            }
            catch (Exception exception) when (exception is not OperationCanceledException)
            {
                logger.WebhookPartitionsFailed(exception);
                delay = RetryDelay;
            }

            await Task.Delay(delay, timeProvider, stoppingToken);
        }
    }
}
