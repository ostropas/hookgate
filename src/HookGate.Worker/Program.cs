using HookGate.Hosting;
using HookGate.Infrastructure;
using HookGate.Infrastructure.Delivery;
using HookGate.Infrastructure.Messaging;
using HookGate.Infrastructure.Persistence;
using HookGate.Worker.Configuration;
using HookGate.Worker.Delivery;
using HookGate.Worker.FanOut;
using HookGate.Worker.Hosting;
using HookGate.Worker.Maintenance;
using HookGate.Worker.Publishing;
using Microsoft.Extensions.Options;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddWorkerOptions();
builder.Services.AddPostgres();
builder.Services.AddSingleton<MonthlyPartitions>();
builder.Services.AddOutboxPublishing();
builder.Services.AddFanOut();
builder.Services.AddDelivery();
builder.Services.AddRetention();
builder.Services.AddHostedService<OutboxPublisherService>();
builder.Services.AddHostedService<FanOutService>();
builder.Services.AddHostedService<DeliveryExecutorService>();
builder.Services.AddHostedService<MaintenanceService>();

// The services stop side by side, so the timeout is the longest wait of any one of them: a publishing pass waiting
// for the broker's answer, or requests already sent to subscribers finishing, before each records its outcome.
builder.Services.AddOptions<HostOptions>()
    .Configure<IOptions<KafkaOptions>, IOptions<DeliveryOptions>>((host, kafka, delivery) =>
    {
        host.ServicesStopConcurrently = true;
        host.ShutdownTimeout = TimeSpan.FromTicks(Math.Max(kafka.Value.MessageTimeout.Ticks, delivery.Value.RequestTimeout.Ticks))
            + TimeSpan.FromSeconds(15);
    });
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
