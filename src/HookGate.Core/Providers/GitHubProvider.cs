using System.Diagnostics.CodeAnalysis;

namespace HookGate.Core.Providers;

internal sealed class GitHubProvider : WebhookProvider
{
    public const string SignatureHeader = "X-Hub-Signature-256";
    public const string DeliveryHeader = "X-GitHub-Delivery";

    private const string Scheme = "sha256=";

    public override string Name => "github";

    public override bool TryReadSignature(HeaderLookup headers, [NotNullWhen(true)] out WebhookSignature? signature)
    {
        ArgumentNullException.ThrowIfNull(headers);

        signature = null;
        var header = headers(SignatureHeader);
        if (header is null
            || !header.StartsWith(Scheme, StringComparison.Ordinal)
            || !Sha256Hex.TryDecode(header.AsSpan(Scheme.Length), out var digest))
        {
            return false;
        }

        signature = new WebhookSignature(ReadOnlyMemory<byte>.Empty, [digest], Timestamp: null);
        return true;
    }

    public override bool TryReadDeliveryId(HeaderLookup headers, ReadOnlySpan<byte> body, [NotNullWhen(true)] out string? deliveryId)
    {
        ArgumentNullException.ThrowIfNull(headers);

        deliveryId = headers(DeliveryHeader);
        return DeliveryId.IsValid(deliveryId);
    }
}
