using Confluent.Kafka;
using HookGate.Infrastructure.FanOut;

namespace HookGate.Worker.FanOut;

internal sealed class FanOutService(FanOutConsumer consumer, IHostApplicationLifetime lifetime, ILogger<FanOutService> logger)
    : BackgroundService
{
    // Consume blocks for up to a second at a time; run off the thread that starts the host.
    protected override Task ExecuteAsync(CancellationToken stoppingToken) => Task.Run(() => RunAsync(stoppingToken), stoppingToken);

    private async Task RunAsync(CancellationToken stoppingToken)
    {
        try
        {
            await consumer.RunAsync(stoppingToken);
        }
        catch (KafkaException exception) when (exception.Error.IsFatal)
        {
            logger.ConsumerFailed(exception.Error.Code, exception.Error.Reason);
            Environment.ExitCode = 1;
            lifetime.StopApplication();
        }
    }
}
