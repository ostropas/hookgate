using System.Globalization;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Options;

namespace HookGate.Infrastructure.Messaging;

public sealed class KafkaTopic(IAdminClient adminClient, IOptions<KafkaOptions> options)
{
    private static readonly TimeSpan RequestTimeout = TimeSpan.FromSeconds(10);

    public string Name => options.Value.Topic;

    // An existing topic is left as it is: changing partitions or retention is an operator's decision.
    public async Task<bool> CreateIfMissingAsync(CancellationToken cancellationToken)
    {
        var kafka = options.Value;
        var specification = new TopicSpecification
        {
            Name = kafka.Topic,
            NumPartitions = kafka.TopicPartitions,
            ReplicationFactor = kafka.ReplicationFactor,
            Configs = new Dictionary<string, string>
            {
                ["retention.ms"] = ((long)kafka.TopicRetention.TotalMilliseconds).ToString(CultureInfo.InvariantCulture),
                ["max.message.bytes"] = KafkaClients.MaxMessageBytes.ToString(CultureInfo.InvariantCulture),
            },
        };

        try
        {
            await adminClient.CreateTopicsAsync(
                [specification],
                new CreateTopicsOptions { RequestTimeout = RequestTimeout, OperationTimeout = RequestTimeout }).WaitAsync(cancellationToken);
            return true;
        }
        catch (CreateTopicsException exception) when (exception.Results.All(result => result.Error.Code == ErrorCode.TopicAlreadyExists))
        {
            return false;
        }
    }

    public async Task<int?> MaxMessageBytesAsync(CancellationToken cancellationToken)
    {
        var resource = new ConfigResource { Type = ResourceType.Topic, Name = Name };
        var results = await adminClient.DescribeConfigsAsync([resource], new DescribeConfigsOptions { RequestTimeout = RequestTimeout })
            .WaitAsync(cancellationToken);
        return results.Single().Entries.TryGetValue("max.message.bytes", out var entry)
            && int.TryParse(entry.Value, NumberStyles.None, CultureInfo.InvariantCulture, out var bytes)
                ? bytes
                : null;
    }

    public static int RequiredMaxMessageBytes => KafkaClients.MaxMessageBytes;

    public bool Exists(TimeSpan timeout)
    {
        var metadata = adminClient.GetMetadata(Name, timeout);
        return metadata.Topics.Any(topic => topic.Topic == Name && topic.Error.Code == ErrorCode.NoError);
    }
}
