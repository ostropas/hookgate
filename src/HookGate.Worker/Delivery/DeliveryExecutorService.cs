using System.Threading.Channels;
using HookGate.Infrastructure.Delivery;
using HookGate.Infrastructure.Persistence;
using Microsoft.Extensions.Options;
using Npgsql;

namespace HookGate.Worker.Delivery;

// Keeps up to Delivery:MaxConcurrency deliveries in flight. It claims more when a slot frees, when new
// deliveries are inserted (NOTIFY), when the next scheduled retry comes due, or after Delivery:PollInterval.
internal sealed class DeliveryExecutorService(
    DeliveryExecutor executor,
    NpgsqlDataSource dataSource,
    IOptions<DeliveryOptions> options,
    TimeProvider timeProvider,
    ILogger<DeliveryExecutorService> logger) : BackgroundService
{
    private static readonly TimeSpan MaxRetryDelay = TimeSpan.FromSeconds(30);

    // One pending wake-up is enough: a pass claims everything that is due, however many signals arrived.
    private readonly Channel<bool> _wake = Channel.CreateBounded<bool>(new BoundedChannelOptions(1) { FullMode = BoundedChannelFullMode.DropWrite });
    private readonly HashSet<Task> _inFlight = [];
    private readonly Lock _inFlightLock = new();

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var notifications = Task.Run(() => ListenAsync(stoppingToken), stoppingToken);
        var failures = 0;
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    var free = options.Value.MaxConcurrency - InFlightCount;
                    if (free > 0)
                    {
                        var claimed = await executor.ClaimAsync(free, stoppingToken);
                        foreach (var delivery in await executor.StartAsync(claimed))
                        {
                            Track(delivery);
                        }

                        failures = 0;
                        if (claimed.Count == free)
                        {
                            continue;
                        }
                    }

                    await WaitAsync(free > 0 ? await UntilNextDueAsync(stoppingToken) : options.Value.PollInterval, stoppingToken);
                }
                catch (Exception exception) when (exception is not OperationCanceledException)
                {
                    failures++;
                    var delay = TimeSpan.FromSeconds(Math.Min(Math.Pow(2, Math.Min(failures - 1, 10)), MaxRetryDelay.TotalSeconds));
                    logger.DeliveryPassFailed(exception, delay);
                    await Task.Delay(delay, timeProvider, stoppingToken);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
        }

        // Requests already sent finish and record their outcome; each is bounded by Delivery:RequestTimeout.
        Task[] remaining;
        lock (_inFlightLock)
        {
            remaining = [.. _inFlight];
        }

        // A delivery that failed has been logged where it failed; shutdown only waits for it.
        await Task.WhenAll(remaining).ContinueWith(_ => { }, CancellationToken.None, TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        await notifications;
    }

    private int InFlightCount
    {
        get
        {
            lock (_inFlightLock)
            {
                return _inFlight.Count;
            }
        }
    }

    private void Track(Task<DeliveryOutcome> delivery)
    {
        lock (_inFlightLock)
        {
            _inFlight.Add(delivery);
        }

        delivery.ContinueWith(
            completed =>
            {
                lock (_inFlightLock)
                {
                    _inFlight.Remove(completed);
                }

                if (completed.IsFaulted)
                {
                    logger.DeliveryFailedUnexpectedly(completed.Exception);
                }

                _wake.Writer.TryWrite(true);
            },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    private async Task<TimeSpan> UntilNextDueAsync(CancellationToken cancellationToken)
    {
        var poll = options.Value.PollInterval;
        if (await executor.NextDueAsync(cancellationToken) is not { } next)
        {
            return poll;
        }

        var untilNext = next - timeProvider.GetUtcNow();
        return untilNext < poll ? untilNext : poll;
    }

    private async Task WaitAsync(TimeSpan timeout, CancellationToken stoppingToken)
    {
        if (timeout <= TimeSpan.Zero)
        {
            return;
        }

        using var timer = new CancellationTokenSource(timeout, timeProvider);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(timer.Token, stoppingToken);
        try
        {
            await _wake.Reader.ReadAsync(linked.Token);
        }
        catch (OperationCanceledException) when (!stoppingToken.IsCancellationRequested)
        {
        }
    }

    private async Task ListenAsync(CancellationToken stoppingToken)
    {
        await using var listener = new PostgresListener(dataSource, DeliveryExecutor.NotificationChannel);
        var failures = 0;
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                if (await listener.WaitAsync(options.Value.PollInterval, stoppingToken))
                {
                    _wake.Writer.TryWrite(true);
                }

                failures = 0;
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception exception)
            {
                failures++;
                var delay = TimeSpan.FromSeconds(Math.Min(Math.Pow(2, Math.Min(failures - 1, 10)), MaxRetryDelay.TotalSeconds));
                logger.DeliveryListenFailed(exception, delay);
                try
                {
                    await Task.Delay(delay, timeProvider, stoppingToken);
                }
                catch (OperationCanceledException)
                {
                    return;
                }
            }
        }
    }
}
