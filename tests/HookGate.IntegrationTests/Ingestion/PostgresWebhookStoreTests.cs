using System.Text;
using HookGate.Core.Ingestion;
using HookGate.Infrastructure.Ingestion;
using HookGate.Infrastructure.Messaging;
using HookGate.IntegrationTests.Infrastructure;
using Npgsql;

namespace HookGate.IntegrationTests.Ingestion;

public sealed class PostgresWebhookStoreTests(PostgresFixture postgres)
{
    [Fact]
    public async Task The_outbox_row_records_the_size_of_the_body_as_jsonb_prints_it()
    {
        var webhook = Webhook("""{"a":[1,2],"b":1e3}""");

        Assert.Equal(StoreOutcome.Stored, await new PostgresWebhookStore(postgres.DataSource).StoreAsync(webhook, TestContext.Current.CancellationToken));

        await using var read = postgres.DataSource.CreateCommand("SELECT body_bytes FROM outbox WHERE event_id = $1");
        read.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = webhook.EventId });
        Assert.Equal(Encoding.UTF8.GetByteCount("""{"a": [1, 2], "b": 1000}"""), await read.ExecuteScalarAsync(TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task A_body_that_prints_larger_than_an_event_may_carry_is_rejected_and_nothing_is_kept()
    {
        // Each 5-byte "1e32," prints as 35 bytes, so about 2.5 MB arrives and about 17 MB would be published.
        var count = (KafkaClients.MaxBodyBytes / 35) + 1;
        var webhook = Webhook("[" + string.Join(',', Enumerable.Repeat("1e32", count)) + "]");

        Assert.Equal(StoreOutcome.BodyRejected, await new PostgresWebhookStore(postgres.DataSource).StoreAsync(webhook, TestContext.Current.CancellationToken));

        await using var stored = postgres.DataSource.CreateCommand(
            "SELECT (SELECT count(*) FROM webhook_keys WHERE delivery_id = $1) + (SELECT count(*) FROM webhooks WHERE id = $2)");
        stored.Parameters.Add(new NpgsqlParameter<string> { TypedValue = webhook.DeliveryId });
        stored.Parameters.Add(new NpgsqlParameter<Guid> { TypedValue = webhook.EventId });
        Assert.Equal(0L, await stored.ExecuteScalarAsync(TestContext.Current.CancellationToken));
    }

    private static IncomingWebhook Webhook(string body) =>
        new(Guid.CreateVersion7(), "acme", "github", Guid.NewGuid().ToString(), DateTimeOffset.UtcNow, Encoding.UTF8.GetBytes(body));
}
