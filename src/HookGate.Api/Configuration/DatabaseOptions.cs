using System.ComponentModel.DataAnnotations;

namespace HookGate.Api.Configuration;

/// <summary>PostgreSQL connection settings, read from <c>ConnectionStrings:Postgres</c>.</summary>
public sealed class DatabaseOptions
{
    public const string ConnectionStringName = "Postgres";

    [Required(AllowEmptyStrings = false)]
    public string ConnectionString { get; set; } = string.Empty;
}
