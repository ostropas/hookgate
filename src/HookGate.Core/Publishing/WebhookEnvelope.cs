using System.Buffers;
using System.Text.Json;

namespace HookGate.Core.Publishing;

public static class WebhookEnvelope
{
    public static byte[] Serialize(WebhookEvent webhookEvent)
    {
        ArgumentNullException.ThrowIfNull(webhookEvent);

        var buffer = new ArrayBufferWriter<byte>(webhookEvent.Body.Length + 256);
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            writer.WriteString("id", webhookEvent.Id);
            writer.WriteString("tenantId", webhookEvent.TenantId);
            writer.WriteString("provider", webhookEvent.Provider);
            writer.WriteString("deliveryId", webhookEvent.DeliveryId);
            writer.WriteString("receivedAt", webhookEvent.ReceivedAt);
            writer.WritePropertyName("body");

            // The body comes from a jsonb column, so PostgreSQL has already checked that it is valid JSON.
            writer.WriteRawValue(webhookEvent.Body, skipInputValidation: true);
            writer.WriteEndObject();
        }

        return buffer.WrittenSpan.ToArray();
    }
}
