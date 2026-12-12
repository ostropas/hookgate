using HookGate.Core.Ingestion;
using Microsoft.EntityFrameworkCore;

namespace HookGate.Infrastructure.Persistence;

public sealed class HookGateDbContext(DbContextOptions<HookGateDbContext> options) : DbContext(options)
{
    private const int ProviderNameMaxLength = 32;

    // W3C trace context, version 00: 2 + 1 + 32 + 1 + 16 + 1 + 2 characters.
    internal const int TraceParentMaxLength = 55;

    public const int LastErrorMaxLength = 500;

    public const int SubscriptionUrlMaxLength = 2048;

    private const int DeliveryStatusMaxLength = 16;

    public DbSet<TenantSecret> TenantSecrets => Set<TenantSecret>();

    public DbSet<WebhookKey> WebhookKeys => Set<WebhookKey>();

    public DbSet<Webhook> Webhooks => Set<Webhook>();

    public DbSet<OutboxMessage> Outbox => Set<OutboxMessage>();

    public DbSet<Subscription> Subscriptions => Set<Subscription>();

    public DbSet<SubscriptionSecret> SubscriptionSecrets => Set<SubscriptionSecret>();

    public DbSet<Delivery> Deliveries => Set<Delivery>();

    public DbSet<DeliveryAttempt> DeliveryAttempts => Set<DeliveryAttempt>();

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

        modelBuilder.Entity<WebhookKey>(entity =>
        {
            entity.ToTable("webhook_keys");
            entity.HasKey(key => new { key.TenantId, key.Provider, key.DeliveryId }).HasName("webhook_keys_pkey");
            entity.Property(key => key.TenantId).HasColumnName("tenant_id").HasMaxLength(TenantSlug.MaxLength);
            entity.Property(key => key.Provider).HasColumnName("provider").HasMaxLength(ProviderNameMaxLength);
            entity.Property(key => key.DeliveryId).HasColumnName("delivery_id").HasMaxLength(Core.Providers.DeliveryId.MaxLength);
            entity.Property(key => key.ReceivedAt).HasColumnName("received_at");
            entity.HasIndex(key => key.ReceivedAt).HasDatabaseName("webhook_keys_received_at_idx");
        });

        modelBuilder.Entity<Webhook>(entity =>
        {
            entity.ToTable("webhooks");
            entity.HasKey(webhook => new { webhook.Id, webhook.ReceivedAt }).HasName("webhooks_pkey");
            entity.Property(webhook => webhook.Id).HasColumnName("id").ValueGeneratedNever();
            entity.Property(webhook => webhook.ReceivedAt).HasColumnName("received_at");
            entity.Property(webhook => webhook.TenantId).HasColumnName("tenant_id").HasMaxLength(TenantSlug.MaxLength);
            entity.Property(webhook => webhook.Provider).HasColumnName("provider").HasMaxLength(ProviderNameMaxLength);
            entity.Property(webhook => webhook.DeliveryId).HasColumnName("delivery_id").HasMaxLength(Core.Providers.DeliveryId.MaxLength);
            entity.Property(webhook => webhook.Body).HasColumnName("body").HasColumnType("jsonb");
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
            entity.Property(message => message.TraceParent).HasColumnName("traceparent").HasMaxLength(TraceParentMaxLength);
            entity.Property(message => message.BodyBytes).HasColumnName("body_bytes");
            entity.Property(message => message.AvailableAt).HasColumnName("available_at");
            entity.Property(message => message.ClaimToken).HasColumnName("claim_token");
            entity.Property(message => message.Attempts).HasColumnName("attempts");
            entity.Property(message => message.ParkedAt).HasColumnName("parked_at");
            entity.Property(message => message.LastError).HasColumnName("last_error").HasMaxLength(LastErrorMaxLength);
            entity.HasIndex(message => new { message.AvailableAt, message.Id })
                .HasDatabaseName("outbox_due_idx")
                .HasFilter("published_at IS NULL AND parked_at IS NULL");
            entity.HasIndex(message => message.PublishedAt)
                .HasDatabaseName("outbox_published_idx")
                .HasFilter("published_at IS NOT NULL");
            entity.HasIndex(message => message.EventReceivedAt)
                .HasDatabaseName("outbox_unpublished_received_idx")
                .HasFilter("published_at IS NULL");
        });

        modelBuilder.Entity<Subscription>(entity =>
        {
            entity.ToTable("subscriptions", table => table.HasCheckConstraint("subscriptions_url_https", "url LIKE 'https://%'"));
            entity.HasKey(subscription => subscription.Id).HasName("subscriptions_pkey");
            entity.Property(subscription => subscription.Id).HasColumnName("id").HasDefaultValueSql("uuidv7()");
            entity.Property(subscription => subscription.TenantId).HasColumnName("tenant_id").HasMaxLength(TenantSlug.MaxLength);
            entity.Property(subscription => subscription.Provider).HasColumnName("provider").HasMaxLength(ProviderNameMaxLength);
            entity.Property(subscription => subscription.Url).HasColumnName("url").HasMaxLength(SubscriptionUrlMaxLength);
            entity.Property(subscription => subscription.Active).HasColumnName("active");
            entity.Property(subscription => subscription.CreatedAt).HasColumnName("created_at");
            entity.HasIndex(subscription => new { subscription.TenantId, subscription.Provider })
                .HasDatabaseName("subscriptions_active_idx")
                .HasFilter("active");
        });

        modelBuilder.Entity<SubscriptionSecret>(entity =>
        {
            entity.ToTable("subscription_secrets");
            entity.HasKey(secret => secret.Id).HasName("subscription_secrets_pkey");
            entity.Property(secret => secret.Id).HasColumnName("id");
            entity.Property(secret => secret.SubscriptionId).HasColumnName("subscription_id");
            entity.Property(secret => secret.Secret).HasColumnName("secret");
            entity.Property(secret => secret.CreatedAt).HasColumnName("created_at");
            entity.Property(secret => secret.ExpiresAt).HasColumnName("expires_at");
            entity.HasIndex(secret => secret.SubscriptionId).HasDatabaseName("subscription_secrets_subscription_idx");
            entity.HasOne<Subscription>().WithMany().HasForeignKey(secret => secret.SubscriptionId)
                .HasConstraintName("subscription_secrets_subscription_fkey").OnDelete(DeleteBehavior.Cascade);
        });

        modelBuilder.Entity<Delivery>(entity =>
        {
            entity.ToTable("deliveries", table => table.HasCheckConstraint(
                "deliveries_status", "status IN ('pending', 'delivered', 'dead', 'cancelled')"));
            entity.HasKey(delivery => new { delivery.Id, delivery.EventReceivedAt }).HasName("deliveries_pkey");
            entity.Property(delivery => delivery.Id).HasColumnName("id").UseIdentityAlwaysColumn();
            entity.Property(delivery => delivery.EventId).HasColumnName("event_id");
            entity.Property(delivery => delivery.EventReceivedAt).HasColumnName("event_received_at");
            entity.Property(delivery => delivery.SubscriptionId).HasColumnName("subscription_id");
            entity.Property(delivery => delivery.TenantId).HasColumnName("tenant_id").HasMaxLength(TenantSlug.MaxLength);
            entity.Property(delivery => delivery.Provider).HasColumnName("provider").HasMaxLength(ProviderNameMaxLength);
            entity.Property(delivery => delivery.Status).HasColumnName("status").HasMaxLength(DeliveryStatusMaxLength);
            entity.Property(delivery => delivery.Attempts).HasColumnName("attempts");
            entity.Property(delivery => delivery.CreatedAt).HasColumnName("created_at");
            entity.Property(delivery => delivery.AvailableAt).HasColumnName("available_at");
            entity.Property(delivery => delivery.ClaimToken).HasColumnName("claim_token");
            entity.Property(delivery => delivery.LastStatusCode).HasColumnName("last_status_code");
            entity.Property(delivery => delivery.LastError).HasColumnName("last_error").HasMaxLength(LastErrorMaxLength);
            entity.Property(delivery => delivery.CompletedAt).HasColumnName("completed_at");
            entity.Property(delivery => delivery.TraceParent).HasColumnName("traceparent").HasMaxLength(TraceParentMaxLength);
            entity.HasIndex(delivery => new { delivery.EventId, delivery.EventReceivedAt, delivery.SubscriptionId })
                .HasDatabaseName("deliveries_event_subscription_key")
                .IsUnique();
            entity.HasIndex(delivery => new { delivery.AvailableAt, delivery.Id })
                .HasDatabaseName("deliveries_due_idx")
                .HasFilter("status = 'pending'");
            entity.HasIndex(delivery => delivery.SubscriptionId)
                .HasDatabaseName("deliveries_leased_idx")
                .HasFilter("status = 'pending' AND claim_token IS NOT NULL");
            entity.HasIndex(delivery => new { delivery.SubscriptionId, delivery.AvailableAt, delivery.Id })
                .HasDatabaseName("deliveries_subscription_due_idx")
                .HasFilter("status = 'pending'");
            entity.HasIndex(delivery => delivery.CompletedAt)
                .HasDatabaseName("deliveries_dead_idx")
                .HasFilter("status = 'dead'");
        });

        modelBuilder.Entity<DeliveryAttempt>(entity =>
        {
            entity.ToTable("delivery_attempts");
            entity.HasKey(attempt => new { attempt.DeliveryId, attempt.EventReceivedAt, attempt.Number }).HasName("delivery_attempts_pkey");
            entity.Property(attempt => attempt.DeliveryId).HasColumnName("delivery_id");
            entity.Property(attempt => attempt.EventReceivedAt).HasColumnName("event_received_at");
            entity.Property(attempt => attempt.Number).HasColumnName("number");
            entity.Property(attempt => attempt.StartedAt).HasColumnName("started_at");
            entity.Property(attempt => attempt.DurationMs).HasColumnName("duration_ms");
            entity.Property(attempt => attempt.StatusCode).HasColumnName("status_code");
            entity.Property(attempt => attempt.Error).HasColumnName("error").HasMaxLength(LastErrorMaxLength);
        });
    }
}
