using System.ComponentModel.DataAnnotations;

namespace HookGate.Infrastructure.Delivery;

public sealed class DeliveryOptions : IValidatableObject
{
    public const string SectionName = "Delivery";

    private static readonly TimeSpan LeaseMargin = TimeSpan.FromSeconds(30);

    private static readonly TimeSpan[] DefaultRetryDelays =
    [
        TimeSpan.FromSeconds(5),
        TimeSpan.FromMinutes(5),
        TimeSpan.FromMinutes(30),
        TimeSpan.FromHours(2),
        TimeSpan.FromHours(5),
        TimeSpan.FromHours(10),
        TimeSpan.FromHours(10),
    ];

    [Range(1, 1000)]
    public int MaxConcurrency { get; set; } = 32;

    [Range(1, 100)]
    public int PerSubscriptionConcurrency { get; set; } = 4;

    // The longest the executor sleeps when nothing wakes it; a retry due sooner wakes it on time.
    [Range(typeof(TimeSpan), "00:00:01", "00:05:00")]
    public TimeSpan PollInterval { get; set; } = TimeSpan.FromSeconds(5);

    [Range(typeof(TimeSpan), "00:00:01", "00:01:00")]
    public TimeSpan AttemptTimeout { get; set; } = TimeSpan.FromSeconds(10);

    // One delivery attempt, the resilience handler's retries included.
    [Range(typeof(TimeSpan), "00:00:02", "00:05:00")]
    public TimeSpan RequestTimeout { get; set; } = TimeSpan.FromSeconds(30);

    [Range(0, 5)]
    public int InnerRetries { get; set; } = 2;

    // Unset means the default. The configuration binder appends to an array that already has elements, so the
    // default can't be the property's initial value.
    public TimeSpan[]? RetryDelays { get; set; }

    public IReadOnlyList<TimeSpan> Schedule => RetryDelays is { Length: > 0 } ? RetryDelays : DefaultRetryDelays;

    [Range(0.0, 0.5)]
    public double RetryJitter { get; set; } = 0.2;

    // For tests and local runs only: lets the Worker connect to loopback and private addresses. Never set in deploy/.
    public bool AllowPrivateNetworks { get; set; }

    // Longer than a whole attempt, so a slow subscriber never has two executors sending it the same delivery.
    public TimeSpan Lease => RequestTimeout + LeaseMargin;

    public IEnumerable<ValidationResult> Validate(ValidationContext validationContext)
    {
        if (RequestTimeout <= AttemptTimeout)
        {
            yield return new ValidationResult("RequestTimeout must be longer than AttemptTimeout.", [nameof(RequestTimeout)]);
        }

        if (Schedule.Count > 20)
        {
            yield return new ValidationResult("RetryDelays must have at most 20 entries.", [nameof(RetryDelays)]);
        }
        else if (Schedule.Any(delay => delay < TimeSpan.FromSeconds(1) || delay > TimeSpan.FromDays(1)))
        {
            yield return new ValidationResult("Every retry delay must be between 1 second and 1 day.", [nameof(RetryDelays)]);
        }
    }
}
