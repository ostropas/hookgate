using System.Diagnostics.CodeAnalysis;

namespace HookGate.Core.Providers;

public abstract class WebhookProvider
{
    public abstract string Name { get; }

    public abstract bool TryReadSignature(HeaderLookup headers, [NotNullWhen(true)] out WebhookSignature? signature);

    public abstract bool TryReadDeliveryId(HeaderLookup headers, ReadOnlySpan<byte> body, [NotNullWhen(true)] out string? deliveryId);
}
