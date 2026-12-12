using System.ComponentModel.DataAnnotations;

namespace HookGate.Api.Configuration;

public sealed class RateLimitOptions : IValidatableObject
{
    public const string SectionName = "RateLimit";

    // Per client address. Providers send for all their tenants from a few addresses, so this guards against
    // floods and stays well above any provider's real rate.
    [Range(1, 100_000)]
    public int PermitsPerSecond { get; set; } = 50;

    [Range(1, 1_000_000)]
    public int Burst { get; set; } = 200;

    // For all clients together, however many addresses a flood comes from. Requests over the connection pool's size
    // wait for a connection; this bounds how many wait.
    [Range(1, 10_000)]
    public int ConcurrentRequests { get; set; } = 64;

    [Range(0, 10_000)]
    public int QueueLimit { get; set; } = 128;

    public IEnumerable<ValidationResult> Validate(ValidationContext validationContext)
    {
        if (Burst < PermitsPerSecond)
        {
            yield return new ValidationResult("Burst must be at least PermitsPerSecond.", [nameof(Burst)]);
        }
    }
}
