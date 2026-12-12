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

    // Ingestion accepts a body nested as deep as the reader's default allows; inside the envelope it is one level deeper.
    private static readonly JsonReaderOptions ReaderOptions = new() { MaxDepth = 128 };

    // Reads the fields the fan-out needs and stops there, so the body, which can be megabytes, is not read at all.
    public static bool TryReadHeader(ReadOnlySpan<byte> envelope, out WebhookEnvelopeHeader header)
    {
        header = default;
        Guid? id = null;
        string? tenantId = null, provider = null;
        DateTimeOffset? receivedAt = null;
        try
        {
            var reader = new Utf8JsonReader(envelope, ReaderOptions);
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
            {
                return false;
            }

            while ((id is null || tenantId is null || provider is null || receivedAt is null)
                && reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
            {
                var name = reader.GetString();
                reader.Read();
                switch (name)
                {
                    case "id" when reader.TokenType == JsonTokenType.String:
                        id = reader.GetGuid();
                        break;
                    case "tenantId" when reader.TokenType == JsonTokenType.String:
                        tenantId = reader.GetString();
                        break;
                    case "provider" when reader.TokenType == JsonTokenType.String:
                        provider = reader.GetString();
                        break;
                    case "receivedAt" when reader.TokenType == JsonTokenType.String:
                        receivedAt = reader.GetDateTimeOffset();
                        break;
                    default:
                        reader.Skip();
                        break;
                }
            }
        }
        catch (Exception exception) when (exception is JsonException or FormatException or InvalidOperationException)
        {
            return false;
        }

        if (id is not { } eventId || string.IsNullOrEmpty(tenantId) || string.IsNullOrEmpty(provider) || receivedAt is not { } received)
        {
            return false;
        }

        header = new WebhookEnvelopeHeader(eventId, tenantId, provider, received);
        return true;
    }
}
