using HookGate.Hosting;
using HookGate.Infrastructure;
using HookGate.Infrastructure.Messaging;
using HookGate.Worker.Configuration;
using HookGate.Worker.Hosting;
using HookGate.Worker.Publishing;
using Microsoft.Extensions.Options;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddWorkerOptions();
builder.Services.AddPostgres();
builder.Services.AddOutboxPublishing();
builder.Services.AddHostedService<OutboxPublisherService>();

// Long enough for a pass that has handed events to the broker to wait for its answer and record the outcome.
builder.Services.AddOptions<HostOptions>()
    .Configure<IOptions<KafkaOptions>>((host, kafka) => host.ShutdownTimeout = kafka.Value.MessageTimeout + TimeSpan.FromSeconds(15));
builder.Services.AddProblemDetails();
builder.Services.AddHookGateHealthChecks()
    .AddCheck<KafkaHealthCheck>("kafka", tags: [HealthRegistration.ReadyTag]);

var app = builder.Build();

app.UseExceptionHandler();
app.UseStatusCodePages();

app.MapHookGateHealthChecks();

app.Lifetime.ApplicationStarted.Register(() =>
{
    var kafka = app.Services.GetRequiredService<IOptions<KafkaOptions>>().Value;
    app.Logger.WorkerStarted(app.Environment.EnvironmentName, kafka.Topic);
});

await app.RunAsync();
