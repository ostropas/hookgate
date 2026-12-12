using System.Text.Json;
using HookGate.Core.Ingestion;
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

    [Fact]
    public void The_header_read_back_from_an_envelope_matches_the_event()
    {
        Assert.True(WebhookEnvelope.TryReadHeader(WebhookEnvelope.Serialize(Event), out var header));

        Assert.Equal(new WebhookEnvelopeHeader(Event.Id, "acme", "github", Event.ReceivedAt), header);
    }

    [Fact]
    public void The_header_is_read_from_an_envelope_whose_body_is_as_deep_as_ingestion_accepts()
    {
        var body = new string('[', 64) + new string(']', 64);
        Assert.Equal(JsonPayloadStatus.Valid, JsonPayload.Check(System.Text.Encoding.UTF8.GetBytes(body)));

        Assert.True(WebhookEnvelope.TryReadHeader(WebhookEnvelope.Serialize(Event with { Body = body }), out var header));
        Assert.Equal(Event.Id, header.Id);
    }

    [Fact]
    public void The_header_is_read_when_the_body_comes_before_it()
    {
        var deep = new string('[', 100) + new string(']', 100);
        var envelope = $$"""{"body":{{deep}},"id":"{{Event.Id}}","tenantId":"acme","provider":"github","receivedAt":"2026-12-12T10:00:00Z"}""";

        Assert.True(WebhookEnvelope.TryReadHeader(System.Text.Encoding.UTF8.GetBytes(envelope), out var header));
        Assert.Equal(Event.Id, header.Id);
    }

    [Theory]
    [InlineData("")]
    [InlineData("[]")]
    [InlineData("{")]
    [InlineData("""{"id":"not-a-guid","tenantId":"acme","provider":"github","receivedAt":"2026-12-12T10:00:00Z"}""")]
    [InlineData("""{"id":"01a26a2c-af9a-72fc-a117-52931e6c60a6","provider":"github","receivedAt":"2026-12-12T10:00:00Z"}""")]
    [InlineData("""{"id":"01a26a2c-af9a-72fc-a117-52931e6c60a6","tenantId":"acme","provider":"github"}""")]
    public void A_message_that_is_not_a_complete_envelope_has_no_header(string message)
    {
        Assert.False(WebhookEnvelope.TryReadHeader(System.Text.Encoding.UTF8.GetBytes(message), out _));
    }
}
