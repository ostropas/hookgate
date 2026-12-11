using HookGate.Core.Security;

namespace HookGate.Api.Ingestion;

internal static class IngestionEndpoints
{
    public static IServiceCollection AddIngestion(this IServiceCollection services)
    {
        services.AddSingleton<SignatureVerifier>();
        services.AddSingleton<WebhookIngestor>();

        return services;
    }

    public static IEndpointRouteBuilder MapIngestionEndpoints(this IEndpointRouteBuilder endpoints)
    {
        var webhooks = endpoints.MapGroup("/webhooks");

        webhooks.MapPost("/{provider}/{tenant}", (string provider, string tenant, HttpContext context, WebhookIngestor ingestor) =>
            ingestor.HandleAsync(provider, tenant, context));

        return endpoints;
    }
}
