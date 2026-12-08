using System.ComponentModel.DataAnnotations;

namespace HookGate.Api.Configuration;

public sealed class IngestionOptions
{
    public const string SectionName = "Ingestion";

    [Range(typeof(TimeSpan), "00:00:30", "01:00:00")]
    public TimeSpan SignatureTolerance { get; set; } = TimeSpan.FromMinutes(5);

    [Range(1024, 10 * 1024 * 1024)]
    public int MaxBodyBytes { get; set; } = 256 * 1024;
}
