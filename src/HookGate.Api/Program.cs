using HookGate.Api.Configuration;
using HookGate.Api.Hosting;
using HookGate.Api.Ingestion;
using HookGate.Api.Protection;
using HookGate.Hosting;
using HookGate.Infrastructure;
using Microsoft.Extensions.Options;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddHookGateOptions();
builder.Services.AddPostgres();
builder.Services.AddHookGateInfrastructure();
builder.Services.AddIngestion();
builder.Services.AddIngestionProtection();
builder.Services.AddHostedService<WebhookPartitionService>();
builder.Services.AddProblemDetails();
builder.Services.AddHookGateHealthChecks();

var app = builder.Build();

app.UseExceptionHandler();
app.UseStatusCodePages();
app.UseIngestionProtection();

app.MapHookGateHealthChecks();
app.MapIngestionEndpoints();

app.Lifetime.ApplicationStarted.Register(() =>
{
    var ingestion = app.Services.GetRequiredService<IOptions<IngestionOptions>>().Value;
    app.Logger.ApiStarted(app.Environment.EnvironmentName, ingestion.SignatureTolerance, ingestion.MaxBodyBytes);
});

await app.MigrateDatabaseIfEnabledAsync();
await app.RunAsync();
