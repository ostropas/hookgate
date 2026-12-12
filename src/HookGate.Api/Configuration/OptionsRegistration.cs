using Microsoft.Extensions.Options;

namespace HookGate.Api.Configuration;

internal static class OptionsRegistration
{
    public static IServiceCollection AddHookGateOptions(this IServiceCollection services)
    {
        services.AddOptions<IngestionOptions>()
            .BindConfiguration(IngestionOptions.SectionName)
            .ValidateOnStart();
        services.AddSingleton<IValidateOptions<IngestionOptions>, IngestionOptionsValidator>();

        return services;
    }
}
