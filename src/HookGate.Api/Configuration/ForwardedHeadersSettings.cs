using System.ComponentModel.DataAnnotations;
using System.Net;

namespace HookGate.Api.Configuration;

// X-Forwarded-For is believed only from these networks: the reverse proxy's. Empty means no proxy, and the
// client is the connection's own address.
public sealed class ForwardedHeadersSettings : IValidatableObject
{
    public const string SectionName = "ForwardedHeaders";

    [MaxLength(16)]
    public string[] KnownNetworks { get; set; } = [];

    public IEnumerable<IPNetwork> Networks => KnownNetworks.Select(network => IPNetwork.Parse(network));

    public IEnumerable<ValidationResult> Validate(ValidationContext validationContext)
    {
        foreach (var network in KnownNetworks)
        {
            if (!IPNetwork.TryParse(network, out _))
            {
                yield return new ValidationResult($"'{network}' is not a network in CIDR notation.", [nameof(KnownNetworks)]);
            }
        }
    }
}
