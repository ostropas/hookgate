using HookGate.Core.Delivery;
using HookGate.Infrastructure.Delivery;
using HookGate.Infrastructure.FanOut;
using HookGate.Infrastructure.Messaging;
using HookGate.Infrastructure.Outbox;
using HookGate.Infrastructure.Retention;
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

        services.AddOptions<FanOutOptions>()
            .BindConfiguration(FanOutOptions.SectionName)
            .ValidateOnStart();
        services.AddSingleton<IValidateOptions<FanOutOptions>, FanOutOptionsValidator>();

        services.AddOptions<DeliveryOptions>()
            .BindConfiguration(DeliveryOptions.SectionName)
            .ValidateOnStart();
        services.AddSingleton<IValidateOptions<DeliveryOptions>, DeliveryOptionsValidator>();

        // A retry can't be due after its webhook is gone.
        services.AddOptions<RetentionOptions>()
            .BindConfiguration(RetentionOptions.SectionName)
            .Validate<IOptions<DeliveryOptions>>(
                (retention, delivery) => OutlastsRetries(retention, delivery.Value),
                "Retention:Webhooks must be longer than the whole Delivery:RetryDelays schedule plus a day.")
            .ValidateOnStart();
        services.AddSingleton<IValidateOptions<RetentionOptions>, RetentionOptionsValidator>();

        return services;
    }

    private static bool OutlastsRetries(RetentionOptions retention, DeliveryOptions delivery)
    {
        try
        {
            return retention.Webhooks > new RetrySchedule(delivery.Schedule, delivery.RetryJitter).Longest + TimeSpan.FromDays(1);
        }
        catch (ArgumentException)
        {
            // An invalid schedule is reported by the Delivery options' own validation.
            return true;
        }
    }
}
