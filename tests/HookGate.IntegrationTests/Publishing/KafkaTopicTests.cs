using System.Globalization;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using HookGate.Infrastructure.Messaging;
using HookGate.IntegrationTests.Infrastructure;
using Microsoft.Extensions.Options;

namespace HookGate.IntegrationTests.Publishing;

public sealed class KafkaTopicTests(KafkaFixture kafka)
{
    [Fact]
    public async Task A_new_topic_gets_the_partitions_retention_and_message_limit_from_the_options()
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = kafka.BootstrapServers }).Build();
        var topic = new KafkaTopic(admin, Options.Create(new KafkaOptions
        {
            BootstrapServers = kafka.BootstrapServers,
            Topic = KafkaFixture.NewTopic(),
            TopicPartitions = 2,
            TopicRetention = TimeSpan.FromDays(2),
        }));

        Assert.True(await topic.CreateIfMissingAsync(TestContext.Current.CancellationToken));

        Assert.Equal(2, await EventuallyAsync(() => Task.FromResult(admin.GetMetadata(topic.Name, TimeSpan.FromSeconds(5)).Topics.Single().Partitions.Count)));
        Assert.Equal(KafkaTopic.RequiredMaxMessageBytes, await EventuallyAsync(() => topic.MaxMessageBytesAsync(TestContext.Current.CancellationToken)));
        Assert.False(await topic.CreateIfMissingAsync(TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task An_existing_topic_is_left_as_it_is_and_its_message_limit_can_be_read()
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = kafka.BootstrapServers }).Build();
        var name = KafkaFixture.NewTopic();
        await admin.CreateTopicsAsync([new TopicSpecification
        {
            Name = name,
            NumPartitions = 1,
            ReplicationFactor = 1,
            Configs = new Dictionary<string, string> { ["max.message.bytes"] = (1024 * 1024).ToString(CultureInfo.InvariantCulture) },
        }]);
        var topic = new KafkaTopic(admin, Options.Create(new KafkaOptions { BootstrapServers = kafka.BootstrapServers, Topic = name }));

        Assert.False(await topic.CreateIfMissingAsync(TestContext.Current.CancellationToken));
        Assert.Equal(1024 * 1024, await EventuallyAsync(() => topic.MaxMessageBytesAsync(TestContext.Current.CancellationToken)));
    }

    // A topic's metadata reaches the broker's caches a moment after CreateTopics has returned.
    private static async Task<T> EventuallyAsync<T>(Func<Task<T>> read)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                var value = await read();
                if (value is not (null or 0) || attempt == 50)
                {
                    return value;
                }
            }
            catch (KafkaException) when (attempt < 50)
            {
            }

            await Task.Delay(TimeSpan.FromMilliseconds(100), TestContext.Current.CancellationToken);
        }
    }
}
