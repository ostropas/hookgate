using System.Text;
using HookGate.Core.Ingestion;
using HookGate.Core.Security;
using HookGate.Infrastructure.Persistence;
using Microsoft.EntityFrameworkCore;

namespace HookGate.Infrastructure.Ingestion;

internal sealed class PostgresTenantSecretStore(IDbContextFactory<HookGateDbContext> contextFactory) : ITenantSecretStore
{
    public async Task<IReadOnlyList<ReadOnlyMemory<byte>>> GetActiveSecretsAsync(
        string tenantId,
        string provider,
        DateTimeOffset now,
        CancellationToken cancellationToken)
    {
        await using var context = await contextFactory.CreateDbContextAsync(cancellationToken);

        var secrets = await context.TenantSecrets
            .AsNoTracking()
            .Where(secret => secret.TenantId == tenantId
                && secret.Provider == provider
                && (secret.ExpiresAt == null || secret.ExpiresAt > now))
            .OrderByDescending(secret => secret.CreatedAt)
            .ThenByDescending(secret => secret.Id)
            .Select(secret => secret.Secret)
            .Take(SignatureVerifier.MaxActiveSecrets)
            .ToListAsync(cancellationToken);

        return secrets.ConvertAll(secret => (ReadOnlyMemory<byte>)Encoding.UTF8.GetBytes(secret));
    }
}
