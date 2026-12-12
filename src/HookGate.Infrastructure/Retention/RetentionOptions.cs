using System.ComponentModel.DataAnnotations;

namespace HookGate.Infrastructure.Retention;

public sealed class RetentionOptions
{
    public const string SectionName = "Retention";

    // Webhooks, their deliveries and attempts, dropped a month at a time once the whole month is older than this.
    [Range(typeof(TimeSpan), "7.00:00:00", "3650.00:00:00")]
    public TimeSpan Webhooks { get; set; } = TimeSpan.FromDays(90);

    // Longer than any provider retries a delivery: a key deleted earlier would let a late retry be stored twice.
    [Range(typeof(TimeSpan), "1.00:00:00", "365.00:00:00")]
    public TimeSpan DeduplicationKeys { get; set; } = TimeSpan.FromDays(30);

    [Range(typeof(TimeSpan), "01:00:00", "30.00:00:00")]
    public TimeSpan PublishedOutbox { get; set; } = TimeSpan.FromDays(1);

    [Range(typeof(TimeSpan), "00:01:00", "1.00:00:00")]
    public TimeSpan Interval { get; set; } = TimeSpan.FromHours(1);

    // Rows per DELETE, so that no single statement holds locks or bloats a table for long.
    [Range(100, 100_000)]
    public int BatchSize { get; set; } = 1000;
}
