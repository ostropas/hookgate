using System.ComponentModel.DataAnnotations;

namespace HookGate.Api.Configuration;

/// <summary>Limits applied to every inbound webhook before it touches storage.</summary>
public sealed class IngestionOptions
{
    public const string SectionName = "Ingestion";

    /// <summary>
    /// How far the signed timestamp may drift from server time, in either direction.
    /// Requests outside the window are rejected as possible replays.
    /// </summary>
    [Range(typeof(TimeSpan), "00:00:30", "01:00:00")]
    public TimeSpan SignatureTolerance { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>Largest accepted request body. Provider payloads above this are rejected with 413.</summary>
    [Range(1024, 10 * 1024 * 1024)]
    public int MaxBodyBytes { get; set; } = 256 * 1024;
}
