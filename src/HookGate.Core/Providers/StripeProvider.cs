using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using System.Text;
using System.Text.Json;

namespace HookGate.Core.Providers;

internal sealed class StripeProvider : WebhookProvider
{
    public const string SignatureHeader = "Stripe-Signature";

    private const int MaxCandidates = 4;
    private const int MaxTimestampDigits = 12;
    private const long MaxUnixSeconds = 253_402_300_799;

    public override string Name => "stripe";

    public override bool TryReadSignature(HeaderLookup headers, [NotNullWhen(true)] out WebhookSignature? signature)
    {
        ArgumentNullException.ThrowIfNull(headers);

        signature = null;
        var header = headers(SignatureHeader).AsSpan();
        ReadOnlySpan<char> timestampText = default;
        var candidates = new List<ReadOnlyMemory<byte>>(capacity: 2);

        foreach (var range in header.Split(','))
        {
            var element = header[range];
            var separator = element.IndexOf('=');
            if (separator <= 0)
            {
                return false;
            }

            var key = element[..separator];
            var value = element[(separator + 1)..];
            if (key is "t")
            {
                if (!timestampText.IsEmpty)
                {
                    return false;
                }

                timestampText = value;
            }
            else if (key is "v1")
            {
                if (candidates.Count == MaxCandidates || !Sha256Hex.TryDecode(value, out var digest))
                {
                    return false;
                }

                candidates.Add(digest);
            }
        }

        if (candidates.Count == 0
            || timestampText.Length is 0 or > MaxTimestampDigits
            || !long.TryParse(timestampText, NumberStyles.None, CultureInfo.InvariantCulture, out var seconds)
            || seconds > MaxUnixSeconds)
        {
            return false;
        }

        // Stripe signs "{t}.{body}" with t exactly as it appears in the header.
        var prefix = new byte[timestampText.Length + 1];
        Encoding.ASCII.GetBytes(timestampText, prefix);
        prefix[^1] = (byte)'.';

        signature = new WebhookSignature(prefix, candidates, DateTimeOffset.FromUnixTimeSeconds(seconds));
        return true;
    }

    public override bool TryReadDeliveryId(HeaderLookup headers, ReadOnlySpan<byte> body, [NotNullWhen(true)] out string? deliveryId)
    {
        deliveryId = null;
        try
        {
            var reader = new Utf8JsonReader(body);
            if (!reader.Read() || reader.TokenType != JsonTokenType.StartObject)
            {
                return false;
            }

            while (reader.Read() && reader.TokenType == JsonTokenType.PropertyName)
            {
                var isId = reader.ValueTextEquals("id"u8);
                reader.Read();
                if (!isId)
                {
                    reader.Skip();
                    continue;
                }

                deliveryId = reader.TokenType == JsonTokenType.String ? reader.GetString() : null;
                return DeliveryId.IsValid(deliveryId);
            }

            return false;
        }
        catch (Exception exception) when (exception is JsonException or InvalidOperationException)
        {
            deliveryId = null;
            return false;
        }
    }
}
