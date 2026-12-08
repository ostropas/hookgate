using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace HookGate.Api.Hosting;

internal static class HealthChecks
{
    private const string ReadyTag = "ready";

    public static IServiceCollection AddHookGateHealthChecks(this IServiceCollection services)
    {
        // AddNpgSql() without a connection string resolves the NpgsqlDataSource from DI,
        // so the probe uses the same pool and settings as the application.
        services.AddHealthChecks()
            .AddNpgSql(name: "postgres", tags: [ReadyTag], timeout: TimeSpan.FromSeconds(3));

        return services;
    }

    public static IEndpointRouteBuilder MapHookGateHealthChecks(this IEndpointRouteBuilder endpoints)
    {
        // Liveness: the process is up and serving requests. No dependency checks, so a database
        // outage never makes the orchestrator restart healthy pods.
        endpoints.MapHealthChecks("/health/live", new HealthCheckOptions
        {
            Predicate = _ => false,
            ResponseWriter = WriteResponseAsync,
        });

        // Readiness: dependencies are reachable; traffic should be routed here.
        endpoints.MapHealthChecks("/health/ready", new HealthCheckOptions
        {
            Predicate = check => check.Tags.Contains(ReadyTag),
            ResponseWriter = WriteResponseAsync,
        });

        return endpoints;
    }

    private static Task WriteResponseAsync(HttpContext context, HealthReport report)
    {
        var response = new HealthResponse(
            report.Status.ToString(),
            report.TotalDuration.TotalMilliseconds,
            report.Entries.ToDictionary(
                entry => entry.Key,
                entry => new HealthEntryResponse(
                    entry.Value.Status.ToString(),
                    entry.Value.Duration.TotalMilliseconds,
                    entry.Value.Description)));

        return context.Response.WriteAsJsonAsync(
            response,
            HealthJsonContext.Default.HealthResponse,
            contentType: "application/json",
            cancellationToken: context.RequestAborted);
    }
}

internal sealed record HealthResponse(string Status, double DurationMs, Dictionary<string, HealthEntryResponse> Checks);

internal sealed record HealthEntryResponse(string Status, double DurationMs, string? Description);

[JsonSourceGenerationOptions(JsonSerializerDefaults.Web)]
[JsonSerializable(typeof(HealthResponse))]
internal sealed partial class HealthJsonContext : JsonSerializerContext;
