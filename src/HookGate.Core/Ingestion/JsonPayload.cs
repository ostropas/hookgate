using System.Text.Json;

namespace HookGate.Core.Ingestion;

public enum JsonPayloadStatus
{
    Valid,
    Malformed,
    Unstorable,
}

public static class JsonPayload
{
    // jsonb keeps a number as numeric and prints it in full: the 10 bytes [1e131000] come back as 131,003
    // characters. Bounding the exponent keeps the printed body within a small multiple of what arrived, so
    // PostgreSQL can measure it at ingestion without printing gigabytes.
    public const int MaxExponent = 32;

    public static JsonPayloadStatus Check(ReadOnlySpan<byte> body)
    {
        var status = JsonPayloadStatus.Valid;
        try
        {
            var reader = new Utf8JsonReader(body);
            while (reader.Read())
            {
                if (reader.TokenType == JsonTokenType.Number && ExponentExceedsLimit(reader.ValueSpan))
                {
                    status = JsonPayloadStatus.Unstorable;
                }
            }

            return status;
        }
        catch (JsonException)
        {
            return JsonPayloadStatus.Malformed;
        }
    }

    private static bool ExponentExceedsLimit(ReadOnlySpan<byte> number)
    {
        var marker = number.IndexOfAny((byte)'e', (byte)'E');
        if (marker < 0)
        {
            return false;
        }

        var digits = number[(marker + 1)..].TrimStart("+-"u8).TrimStart("0"u8);
        var exponent = 0;
        foreach (var digit in digits)
        {
            exponent = (exponent * 10) + (digit - '0');
            if (exponent > MaxExponent)
            {
                return true;
            }
        }

        return false;
    }
}
