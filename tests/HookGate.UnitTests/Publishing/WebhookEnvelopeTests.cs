using System.Text.Json;
using HookGate.Core.Publishing;

namespace HookGate.UnitTests.Publishing;

public sealed class WebhookEnvelopeTests
{
    private static readonly WebhookEvent Event = new(
        Guid.Parse("01a26a2c-af9a-72fc-a117-52931e6c60a6"),
        "acme",
        "github",
        "72d3162e-cc78-11e3-81ab-4c9367dc0958",
        new DateTimeOffset(2026, 12, 12, 10, 0, 0, 123, TimeSpan.Zero),
        """{"action": "opened", "pull_request": {"number": 7}}""",
        TraceParent: null);

    [Fact]
    public void The_envelope_names_the_event_its_tenant_provider_and_delivery()
    {
        using var envelope = JsonDocument.Parse(WebhookEnvelope.Serialize(Event));
        var root = envelope.RootElement;

        Assert.Equal(Event.Id, root.GetProperty("id").GetGuid());
        Assert.Equal("acme", root.GetProperty("tenantId").GetString());
        Assert.Equal("github", root.GetProperty("provider").GetString());
        Assert.Equal(Event.DeliveryId, root.GetProperty("deliveryId").GetString());
        Assert.Equal(Event.ReceivedAt, root.GetProperty("receivedAt").GetDateTimeOffset());
    }

    [Fact]
    public void The_body_is_embedded_as_json_not_as_a_string()
    {
        using var envelope = JsonDocument.Parse(WebhookEnvelope.Serialize(Event));
        var body = envelope.RootElement.GetProperty("body");

        Assert.Equal(JsonValueKind.Object, body.ValueKind);
        Assert.Equal(7, body.GetProperty("pull_request").GetProperty("number").GetInt32());
    }

    [Fact]
    public void A_body_that_is_not_an_object_is_embedded_as_it_is()
    {
        using var envelope = JsonDocument.Parse(WebhookEnvelope.Serialize(Event with { Body = """[1, "two", null]""" }));

        Assert.Equal(3, envelope.RootElement.GetProperty("body").GetArrayLength());
    }
}
