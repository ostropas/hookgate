using HookGate.Infrastructure.Messaging;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace HookGate.Worker.Hosting;

internal sealed class KafkaHealthCheck(KafkaTopic topic, KafkaProducerState producerState) : IHealthCheck
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(3);

    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        if (producerState.FatalError is { } fatal)
        {
            return new HealthCheckResult(context.Registration.FailureStatus, $"The producer failed fatally: {fatal.Code}.");
        }

        try
        {
            // The metadata request blocks a thread until the broker answers or the timeout passes.
            var exists = await Task.Run(() => topic.Exists(Timeout), cancellationToken);
            return exists
                ? HealthCheckResult.Healthy()
                : new HealthCheckResult(context.Registration.FailureStatus, "The topic does not exist yet.");
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            return new HealthCheckResult(context.Registration.FailureStatus, "The broker did not answer.", exception);
        }
    }
}
