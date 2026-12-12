using HookGate.Infrastructure.Messaging;
using HookGate.Infrastructure.Outbox;
using Microsoft.Extensions.Options;

namespace HookGate.Worker.Configuration;

[OptionsValidator]
internal sealed partial class KafkaOptionsValidator : IValidateOptions<KafkaOptions>;

[OptionsValidator]
internal sealed partial class OutboxOptionsValidator : IValidateOptions<OutboxOptions>;
