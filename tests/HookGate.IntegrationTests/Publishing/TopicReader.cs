using Confluent.Kafka;

namespace HookGate.IntegrationTests.Publishing;

internal static class TopicReader
{
    public static List<ConsumeResult<string, byte[]>> Read(string bootstrapServers, string topic, int count, TimeSpan timeout)
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = bootstrapServers,
            GroupId = $"test-{Guid.NewGuid():n}",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
        };
        using var consumer = new ConsumerBuilder<string, byte[]>(config).Build();
        consumer.Subscribe(topic);

        var messages = new List<ConsumeResult<string, byte[]>>();
        var deadline = DateTime.UtcNow + timeout;
        while (messages.Count < count && DateTime.UtcNow < deadline)
        {
            if (consumer.Consume(TimeSpan.FromMilliseconds(250)) is { IsPartitionEOF: false } result)
            {
                messages.Add(result);
            }
        }

        consumer.Close();
        return messages;
    }
}
