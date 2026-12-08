using System.ComponentModel.DataAnnotations;

namespace HookGate.Api.Configuration;

public sealed class DatabaseOptions
{
    public const string ConnectionStringName = "Postgres";

    [Required(AllowEmptyStrings = false)]
    public string ConnectionString { get; set; } = string.Empty;
}
