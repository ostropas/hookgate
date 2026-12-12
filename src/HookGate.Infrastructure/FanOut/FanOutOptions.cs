using System.ComponentModel.DataAnnotations;

namespace HookGate.Infrastructure.FanOut;

public sealed class FanOutOptions
{
    public const string SectionName = "FanOut";

    [Range(1, 1000)]
    public int BatchSize { get; set; } = 100;

    // How long a batch waits for more messages after its first one; longer means fewer, larger transactions.
    [Range(typeof(TimeSpan), "00:00:00", "00:00:05")]
    public TimeSpan BatchWait { get; set; } = TimeSpan.FromMilliseconds(100);
}
