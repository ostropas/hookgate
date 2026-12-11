using System.Diagnostics.CodeAnalysis;

namespace HookGate.Core.Ingestion;

public static class TenantSlug
{
    public const int MaxLength = 63;

    public static bool IsValid([NotNullWhen(true)] string? value)
    {
        if (value is null || value.Length is 0 or > MaxLength || value[0] == '-')
        {
            return false;
        }

        foreach (var character in value)
        {
            if (character is not ((>= 'a' and <= 'z') or (>= '0' and <= '9') or '-'))
            {
                return false;
            }
        }

        return true;
    }
}
