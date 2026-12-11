using HookGate.Core.Ingestion;
using Microsoft.EntityFrameworkCore;

namespace HookGate.Infrastructure.Persistence;

public sealed class HookGateDbContext(DbContextOptions<HookGateDbContext> options) : DbContext(options)
{
    private const int ProviderNameMaxLength = 32;

    public DbSet<TenantSecret> TenantSecrets => Set<TenantSecret>();

    public DbSet<DeliveryKey> DeliveryKeys => Set<DeliveryKey>();

    public DbSet<Delivery> Deliveries => Set<Delivery>();

    public DbSet<OutboxMessage> Outbox => Set<OutboxMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<TenantSecret>(entity =>
        {
            entity.ToTable("tenant_secrets");
            entity.HasKey(secret => secret.Id).HasName("tenant_secrets_pkey");
            entity.Property(secret => secret.Id).HasColumnName("id");
            entity.Property(secret => secret.TenantId).HasColumnName("tenant_id").HasMaxLength(TenantSlug.MaxLength);
            entity.Property(secret => secret.Provider).HasColumnName("provider").HasMaxLength(ProviderNameMaxLength);
            entity.Property(secret => secret.Secret).HasColumnName("secret");
            entity.Property(secret => secret.CreatedAt).HasColumnName("created_at");
            entity.Property(secret => secret.ExpiresAt).HasColumnName("expires_at");
            entity.HasIndex(secret => new { secret.TenantId, secret.Provider }).HasDatabaseName("tenant_secrets_tenant_provider_idx");
        });

        modelBuilder.Entity<DeliveryKey>(entity =>
        {
            entity.ToTable("delivery_keys");
            entity.HasKey(key => new { key.TenantId, key.Provider, key.DeliveryId }).HasName("delivery_keys_pkey");
            entity.Property(key => key.TenantId).HasColumnName("tenant_id").HasMaxLength(TenantSlug.MaxLength);
            entity.Property(key => key.Provider).HasColumnName("provider").HasMaxLength(ProviderNameMaxLength);
            entity.Property(key => key.DeliveryId).HasColumnName("delivery_id").HasMaxLength(Core.Providers.DeliveryId.MaxLength);
            entity.Property(key => key.ReceivedAt).HasColumnName("received_at");
        });

        modelBuilder.Entity<Delivery>(entity =>
        {
            entity.ToTable("deliveries");
            entity.HasKey(delivery => new { delivery.Id, delivery.ReceivedAt }).HasName("deliveries_pkey");
            entity.Property(delivery => delivery.Id).HasColumnName("id").ValueGeneratedNever();
            entity.Property(delivery => delivery.ReceivedAt).HasColumnName("received_at");
            entity.Property(delivery => delivery.TenantId).HasColumnName("tenant_id").HasMaxLength(TenantSlug.MaxLength);
            entity.Property(delivery => delivery.Provider).HasColumnName("provider").HasMaxLength(ProviderNameMaxLength);
            entity.Property(delivery => delivery.DeliveryId).HasColumnName("delivery_id").HasMaxLength(Core.Providers.DeliveryId.MaxLength);
            entity.Property(delivery => delivery.Body).HasColumnName("body").HasColumnType("jsonb");
        });

        modelBuilder.Entity<OutboxMessage>(entity =>
        {
            entity.ToTable("outbox");
            entity.HasKey(message => message.Id).HasName("outbox_pkey");
            entity.Property(message => message.Id).HasColumnName("id");
            entity.Property(message => message.EventId).HasColumnName("event_id");
            entity.Property(message => message.EventReceivedAt).HasColumnName("event_received_at");
            entity.Property(message => message.CreatedAt).HasColumnName("created_at");
            entity.Property(message => message.PublishedAt).HasColumnName("published_at");
            entity.HasIndex(message => message.Id).HasDatabaseName("outbox_unpublished_idx").HasFilter("published_at IS NULL");
        });
    }
}
