using System.Globalization;
using System.Security.Cryptography;
using System.Text;

namespace HookGate.Core.Delivery;

// https://www.standardwebhooks.com/: v1 signatures are base64 HMAC-SHA256 over "<id>.<timestamp>.<body>".
public static class StandardWebhookSignature
{
    public const string IdHeader = "webhook-id";
    public const string TimestampHeader = "webhook-timestamp";
    public const string SignatureHeader = "webhook-signature";
    public const string SecretPrefix = "whsec_";
    public const int MaxSecrets = 2;

    public static string Sign(string messageId, long timestamp, ReadOnlySpan<byte> body, IReadOnlyList<byte[]> keys)
    {
        ArgumentException.ThrowIfNullOrEmpty(messageId);
        ArgumentNullException.ThrowIfNull(keys);
        if (keys.Count is 0 or > MaxSecrets)
        {
            throw new ArgumentException($"Between 1 and {MaxSecrets} keys are required.", nameof(keys));
        }

        var prefix = Encoding.UTF8.GetBytes(string.Create(CultureInfo.InvariantCulture, $"{messageId}.{timestamp}."));
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        var signatures = new string[keys.Count];
        for (var index = 0; index < keys.Count; index++)
        {
            using var hmac = IncrementalHash.CreateHMAC(HashAlgorithmName.SHA256, keys[index]);
            hmac.AppendData(prefix);
            hmac.AppendData(body);
            hmac.GetHashAndReset(hash);
            signatures[index] = "v1," + Convert.ToBase64String(hash);
        }

        return string.Join(' ', signatures);
    }

    public static bool TryDecodeSecret(string secret, out byte[] key)
    {
        key = [];
        if (secret is null || !secret.StartsWith(SecretPrefix, StringComparison.Ordinal))
        {
            return false;
        }

        try
        {
            key = Convert.FromBase64String(secret[SecretPrefix.Length..]);
        }
        catch (FormatException)
        {
            return false;
        }

        return key.Length is >= 24 and <= 64;
    }
}
