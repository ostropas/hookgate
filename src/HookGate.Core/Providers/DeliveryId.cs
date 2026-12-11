using System.Diagnostics.CodeAnalysis;

namespace HookGate.Core.Providers;

public static class DeliveryId
{
    public const int MaxLength = 128;

    public static bool IsValid([NotNullWhen(true)] string? value)
    {
        if (value is null || value.Length is 0 or > MaxLength)
        {
            return false;
        }

        foreach (var character in value)
        {
            if (character is < '!' or > '~')
            {
                return false;
            }
        }

        return true;
    }
}
