using System.Collections.Frozen;
using System.Diagnostics.CodeAnalysis;

namespace HookGate.Core.Providers;

public static class WebhookProviders
{
    private static readonly FrozenDictionary<string, WebhookProvider> ByName =
        new WebhookProvider[] { new GitHubProvider(), new StripeProvider() }
            .ToFrozenDictionary(provider => provider.Name, StringComparer.Ordinal);

    public static bool TryGet(string name, [NotNullWhen(true)] out WebhookProvider? provider) =>
        ByName.TryGetValue(name, out provider);
}
