using HookGate.Infrastructure.Messaging;
using HookGate.Infrastructure.Outbox;
using Microsoft.Extensions.Options;

namespace HookGate.Worker.Configuration;

internal static class OptionsRegistration
{
    public static IServiceCollection AddWorkerOptions(this IServiceCollection services)
    {
        services.AddOptions<KafkaOptions>()
            .BindConfiguration(KafkaOptions.SectionName)
            .ValidateOnStart();
        services.AddSingleton<IValidateOptions<KafkaOptions>, KafkaOptionsValidator>();

        services.AddOptions<OutboxOptions>()
            .BindConfiguration(OutboxOptions.SectionName)
            .ValidateOnStart();
        services.AddSingleton<IValidateOptions<OutboxOptions>, OutboxOptionsValidator>();

        return services;
    }
}
