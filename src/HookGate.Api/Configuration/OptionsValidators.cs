using Microsoft.Extensions.Options;

namespace HookGate.Api.Configuration;

[OptionsValidator]
internal sealed partial class IngestionOptionsValidator : IValidateOptions<IngestionOptions>;
