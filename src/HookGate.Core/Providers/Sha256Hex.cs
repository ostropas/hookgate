using System.Buffers;
using System.Security.Cryptography;

namespace HookGate.Core.Providers;

internal static class Sha256Hex
{
    public static bool TryDecode(ReadOnlySpan<char> hex, out ReadOnlyMemory<byte> digest)
    {
        digest = default;
        if (hex.Length != SHA256.HashSizeInBytes * 2)
        {
            return false;
        }

        var bytes = new byte[SHA256.HashSizeInBytes];
        if (Convert.FromHexString(hex, bytes, out _, out var written) != OperationStatus.Done || written != bytes.Length)
        {
            return false;
        }

        digest = bytes;
        return true;
    }
}
