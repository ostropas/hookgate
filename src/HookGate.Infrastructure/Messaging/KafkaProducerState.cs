using Confluent.Kafka;

namespace HookGate.Infrastructure.Messaging;

// An idempotent producer that has hit a fatal error refuses every later message; only a new process recovers.
public sealed class KafkaProducerState : IDisposable
{
    private readonly CancellationTokenSource _failed = new();
    private Error? _fatalError;

    public Error? FatalError => Volatile.Read(ref _fatalError);

    public CancellationToken Failed => _failed.Token;

    public void Report(Error error)
    {
        ArgumentNullException.ThrowIfNull(error);
        if (error.IsFatal && Interlocked.CompareExchange(ref _fatalError, error, null) is null)
        {
            // Off the librdkafka thread that reports the error: cancellation runs its callbacks where it is called.
            ThreadPool.QueueUserWorkItem(static failed => failed.Cancel(), _failed, preferLocal: false);
        }
    }

    public void Dispose() => _failed.Dispose();
}
