namespace HookGate.Core.Ingestion;

public interface ITenantSecretStore
{
    Task<IReadOnlyList<ReadOnlyMemory<byte>>> GetActiveSecretsAsync(
        string tenantId,
        string provider,
        DateTimeOffset now,
        CancellationToken cancellationToken);
}
