using System.ComponentModel.DataAnnotations;

namespace HookGate.Infrastructure.Messaging;

public sealed class KafkaOptions
{
    public const string SectionName = "Kafka";

    [Required(AllowEmptyStrings = false)]
    public string BootstrapServers { get; set; } = string.Empty;

    [Required]
    [RegularExpression("^[A-Za-z0-9._-]{1,249}$")]
    public string Topic { get; set; } = "webhooks";

    [Range(1, 1000)]
    public int TopicPartitions { get; set; } = 3;

    [Range(1, 5)]
    public short ReplicationFactor { get; set; } = 1;

    [Range(typeof(TimeSpan), "01:00:00", "365.00:00:00")]
    public TimeSpan TopicRetention { get; set; } = TimeSpan.FromDays(7);

    [Required]
    [RegularExpression("^[A-Za-z0-9._-]{1,249}$")]
    public string ConsumerGroup { get; set; } = "hookgate-fanout";

    [Range(typeof(TimeSpan), "00:00:05", "00:05:00")]
    public TimeSpan MessageTimeout { get; set; } = TimeSpan.FromSeconds(30);
}
