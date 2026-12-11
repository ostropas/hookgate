using System.Security.Cryptography;
using HookGate.Core.Providers;

namespace HookGate.Core.Security;

public sealed class SignatureVerifier
{
    public const int MaxActiveSecrets = 2;

    private readonly byte[] _decoyKey = RandomNumberGenerator.GetBytes(SHA256.HashSizeInBytes);

    public bool Verify(WebhookSignature signature, ReadOnlySpan<byte> body, IReadOnlyList<ReadOnlyMemory<byte>> secrets)
    {
        ArgumentNullException.ThrowIfNull(signature);
        ArgumentNullException.ThrowIfNull(secrets);

        Span<byte> computed = stackalloc byte[SHA256.HashSizeInBytes];
        var matched = false;

        // Always the same number of HMACs: a tenant with no secrets, or with one, costs as much as a tenant
        // in rotation, so response time doesn't reveal which tenants exist.
        for (var index = 0; index < MaxActiveSecrets; index++)
        {
            var isReal = index < secrets.Count;
            using var hmac = IncrementalHash.CreateHMAC(HashAlgorithmName.SHA256, isReal ? secrets[index].Span : _decoyKey);
            hmac.AppendData(signature.SignedPrefix.Span);
            hmac.AppendData(body);
            hmac.GetHashAndReset(computed);

            foreach (var candidate in signature.Candidates)
            {
                matched |= CryptographicOperations.FixedTimeEquals(computed, candidate.Span) & isReal;
            }
        }

        return matched;
    }
}
