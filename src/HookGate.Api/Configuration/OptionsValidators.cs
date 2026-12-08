using Microsoft.Extensions.Options;

namespace HookGate.Api.Configuration;

// Compile-time generated validators: no reflection over DataAnnotations at startup,
// and the rules run once via ValidateOnStart so a bad config fails the deploy, not the first request.

[OptionsValidator]
internal sealed partial class IngestionOptionsValidator : IValidateOptions<IngestionOptions>;

[OptionsValidator]
internal sealed partial class DatabaseOptionsValidator : IValidateOptions<DatabaseOptions>;
