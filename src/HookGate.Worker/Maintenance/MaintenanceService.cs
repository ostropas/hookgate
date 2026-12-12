using HookGate.Infrastructure.Persistence;
using HookGate.Infrastructure.Retention;
using Microsoft.Extensions.Options;

namespace HookGate.Worker.Maintenance;

// The API creates the webhooks partitions it inserts into; the Worker creates those of the tables it writes and
// removes old data from all of them.
internal sealed class MaintenanceService(
    MonthlyPartitions partitions,
    RetentionJob retention,
    IOptions<RetentionOptions> options,
    TimeProvider timeProvider,
    ILogger<MaintenanceService> logger) : BackgroundService
{
    private const int MonthsAhead = 1;

    private static readonly TimeSpan RetryDelay = TimeSpan.FromMinutes(1);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            var delay = options.Value.Interval;
            try
            {
                foreach (var table in new[] { PartitionedTable.Deliveries, PartitionedTable.DeliveryAttempts })
                {
                    foreach (var partition in await partitions.EnsureAsync(table, timeProvider.GetUtcNow(), MonthsAhead, stoppingToken))
                    {
                        logger.PartitionCreated(partition);
                    }
                }

                var pass = await retention.RunAsync(stoppingToken);
                if (pass.Ran)
                {
                    logger.RetentionRan(pass.DroppedPartitions.Count, pass.DeletedKeys, pass.DeletedOutboxRows);
                }
            }
            catch (Exception exception) when (exception is not OperationCanceledException)
            {
                logger.MaintenanceFailed(exception, RetryDelay);
                delay = RetryDelay;
            }

            await Task.Delay(delay, timeProvider, stoppingToken);
        }
    }
}
