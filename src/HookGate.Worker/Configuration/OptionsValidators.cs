using HookGate.Infrastructure.Delivery;
using HookGate.Infrastructure.FanOut;
using HookGate.Infrastructure.Messaging;
using HookGate.Infrastructure.Outbox;
using HookGate.Infrastructure.Retention;
using Microsoft.Extensions.Options;

namespace HookGate.Worker.Configuration;

[OptionsValidator]
internal sealed partial class KafkaOptionsValidator : IValidateOptions<KafkaOptions>;

[OptionsValidator]
internal sealed partial class OutboxOptionsValidator : IValidateOptions<OutboxOptions>;

[OptionsValidator]
internal sealed partial class FanOutOptionsValidator : IValidateOptions<FanOutOptions>;

[OptionsValidator]
internal sealed partial class DeliveryOptionsValidator : IValidateOptions<DeliveryOptions>;

[OptionsValidator]
internal sealed partial class RetentionOptionsValidator : IValidateOptions<RetentionOptions>;
