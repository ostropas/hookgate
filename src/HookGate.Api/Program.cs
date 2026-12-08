using HookGate.Api.Configuration;
using HookGate.Api.Hosting;
using Microsoft.Extensions.Options;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddHookGateOptions();
builder.Services.AddPostgres();
builder.Services.AddProblemDetails();
builder.Services.AddHookGateHealthChecks();

var app = builder.Build();

app.UseExceptionHandler();
app.UseStatusCodePages();

app.MapHookGateHealthChecks();

app.Lifetime.ApplicationStarted.Register(() =>
{
    var ingestion = app.Services.GetRequiredService<IOptions<IngestionOptions>>().Value;
    app.Logger.ApiStarted(app.Environment.EnvironmentName, ingestion.SignatureTolerance, ingestion.MaxBodyBytes);
});

await app.RunAsync();

// Exposes the entry point to WebApplicationFactory<Program> in integration tests.
public partial class Program;
