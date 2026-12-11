using HookGate.Core.Providers;

namespace HookGate.UnitTests.Providers;

internal static class Headers
{
    public static HeaderLookup None { get; } = _ => null;

    public static HeaderLookup Of(params (string Name, string Value)[] headers)
    {
        var byName = headers.ToDictionary(header => header.Name, header => header.Value, StringComparer.OrdinalIgnoreCase);
        return name => byName.GetValueOrDefault(name);
    }
}
