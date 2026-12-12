using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace HookGate.Hosting;

public static class HealthRegistration
{
    public const string ReadyTag = "ready";

    public static IHealthChecksBuilder AddHookGateHealthChecks(this IServiceCollection services)
    {
        // Without a connection string AddNpgSql() uses the NpgsqlDataSource from DI, i.e. the app's own pool.
        return services.AddHealthChecks()
            .AddNpgSql(name: "postgres", tags: [ReadyTag], timeout: TimeSpan.FromSeconds(3));
    }

    public static IEndpointRouteBuilder MapHookGateHealthChecks(this IEndpointRouteBuilder endpoints)
    {
        // No dependency checks: a database outage must not make the orchestrator restart healthy pods.
        endpoints.MapHealthChecks("/health/live", new HealthCheckOptions
        {
            Predicate = _ => false,
            ResponseWriter = WriteResponseAsync,
        });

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
