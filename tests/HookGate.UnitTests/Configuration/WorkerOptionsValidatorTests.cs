using HookGate.Infrastructure.Messaging;
using HookGate.Infrastructure.Outbox;
using HookGate.Worker.Configuration;

namespace HookGate.UnitTests.Configuration;

public sealed class WorkerOptionsValidatorTests
{
    private static readonly KafkaOptions ValidKafka = new() { BootstrapServers = "kafka:9092" };

    [Fact]
    public void Kafka_defaults_with_bootstrap_servers_are_valid()
    {
        var result = new KafkaOptionsValidator().Validate(name: null, ValidKafka);

        Assert.True(result.Succeeded, result.FailureMessage);
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    public void Kafka_without_bootstrap_servers_is_rejected(string value)
    {
        var result = new KafkaOptionsValidator().Validate(name: null, new KafkaOptions { BootstrapServers = value });

        Assert.True(result.Failed);
        Assert.Contains(nameof(KafkaOptions.BootstrapServers), result.FailureMessage, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData("")]
    [InlineData("web hooks")]
    [InlineData("webhooks/received")]
    public void Topic_names_kafka_would_refuse_are_rejected(string topic)
    {
        var options = new KafkaOptions { BootstrapServers = ValidKafka.BootstrapServers, Topic = topic };

        var result = new KafkaOptionsValidator().Validate(name: null, options);

        Assert.True(result.Failed);
        Assert.Contains(nameof(KafkaOptions.Topic), result.FailureMessage, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(600)]
    public void Message_timeout_outside_5s_to_5min_is_rejected(int seconds)
    {
        var options = new KafkaOptions { BootstrapServers = ValidKafka.BootstrapServers, MessageTimeout = TimeSpan.FromSeconds(seconds) };

        var result = new KafkaOptionsValidator().Validate(name: null, options);

        Assert.True(result.Failed);
        Assert.Contains(nameof(KafkaOptions.MessageTimeout), result.FailureMessage, StringComparison.Ordinal);
    }

    [Fact]
    public void Outbox_defaults_are_valid()
    {
        var result = new OutboxOptionsValidator().Validate(name: null, new OutboxOptions());

        Assert.True(result.Succeeded, result.FailureMessage);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1001)]
    public void Batch_size_outside_1_to_1000_is_rejected(int batchSize)
    {
        var result = new OutboxOptionsValidator().Validate(name: null, new OutboxOptions { BatchSize = batchSize });

        Assert.True(result.Failed);
        Assert.Contains(nameof(OutboxOptions.BatchSize), result.FailureMessage, StringComparison.Ordinal);
    }
}
