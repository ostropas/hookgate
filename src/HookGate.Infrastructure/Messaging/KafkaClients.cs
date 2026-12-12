using Confluent.Kafka;
using Microsoft.Extensions.Logging;

namespace HookGate.Infrastructure.Messaging;

internal static class KafkaClients
{
    private const string ClientId = "hookgate-worker";

    // Ingestion refuses a body whose jsonb text is larger than MaxBodyBytes, which leaves room for the envelope's
    // other fields; an event that still doesn't fit is parked rather than retried.
    public const int MaxMessageBytes = 16 * 1024 * 1024;

    public const int MaxBodyBytes = MaxMessageBytes - (64 * 1024);

    public static ProducerConfig Producer(KafkaOptions options) => new()
    {
        BootstrapServers = options.BootstrapServers,
        ClientId = ClientId,
        Acks = Acks.All,
        EnableIdempotence = true,
        MessageTimeoutMs = (int)options.MessageTimeout.TotalMilliseconds,
        MessageMaxBytes = MaxMessageBytes,
        LingerMs = 5,
        CompressionType = CompressionType.Lz4,
        AllowAutoCreateTopics = false,
    };

    // Offsets are stored and committed by hand, only after the deliveries for the messages are committed in PostgreSQL.
    public static ConsumerConfig Consumer(KafkaOptions options) => new()
    {
        BootstrapServers = options.BootstrapServers,
        ClientId = ClientId,
        GroupId = options.ConsumerGroup,
        EnableAutoCommit = false,
        EnableAutoOffsetStore = false,
        AutoOffsetReset = AutoOffsetReset.Earliest,
        AllowAutoCreateTopics = false,
        FetchMaxBytes = MaxMessageBytes * 2,
        MaxPartitionFetchBytes = MaxMessageBytes,
    };

    // A metadata request for a missing topic would otherwise let a broker with auto-creation on create it with
    // the broker's defaults, a 1 MiB message limit among them, before the Worker creates it with its own.
    public static AdminClientConfig Admin(KafkaOptions options) => new()
    {
        BootstrapServers = options.BootstrapServers,
        ClientId = ClientId,
        AllowAutoCreateTopics = false,
    };

    public static void LogTo(ILogger logger, LogMessage message)
    {
        var level = (LogLevel)message.LevelAs(LogLevelType.MicrosoftExtensionsLogging);
        logger.KafkaClientLog(level, message.Facility, message.Message);
    }

    // The client also reports a transient error through its log, at warning level, so here it only goes to debug.
    public static void LogTo(ILogger logger, Error error)
    {
        if (error.IsFatal)
        {
            logger.KafkaClientFatalError(error.Code, error.Reason);
        }
        else
        {
            logger.KafkaClientError(error.Code, error.Reason);
        }
    }
}
