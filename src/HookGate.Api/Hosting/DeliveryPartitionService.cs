using HookGate.Infrastructure.Persistence;

namespace HookGate.Api.Hosting;

internal sealed class DeliveryPartitionService(
    DeliveryPartitions partitions,
    TimeProvider timeProvider,
    ILogger<DeliveryPartitionService> logger) : BackgroundService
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
                foreach (var partition in await partitions.EnsureAsync(timeProvider.GetUtcNow(), MonthsAhead, stoppingToken))
                {
                    logger.DeliveryPartitionCreated(partition);
                }
            }
            catch (Exception exception) when (exception is not OperationCanceledException)
            {
                logger.DeliveryPartitionsFailed(exception);
                delay = RetryDelay;
            }

            await Task.Delay(delay, timeProvider, stoppingToken);
        }
    }
}
