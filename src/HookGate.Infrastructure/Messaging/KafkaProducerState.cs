using Confluent.Kafka;

namespace HookGate.Infrastructure.Messaging;

// An idempotent producer that has hit a fatal error refuses every later message; only a new process recovers.
public sealed class KafkaProducerState
{
    private Error? _fatalError;

    public Error? FatalError => Volatile.Read(ref _fatalError);

    public void Report(Error error)
    {
        ArgumentNullException.ThrowIfNull(error);
        if (error.IsFatal)
        {
            Interlocked.CompareExchange(ref _fatalError, error, null);
        }
    }
}
