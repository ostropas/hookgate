using System.Diagnostics;
using HookGate.Api.Configuration;
using HookGate.Core.Ingestion;
using HookGate.Core.Providers;
using HookGate.Core.Security;
using Microsoft.AspNetCore.Http.HttpResults;
using Microsoft.Extensions.Options;

namespace HookGate.Api.Ingestion;

internal sealed class WebhookIngestor(
    IOptions<IngestionOptions> options,
    TimeProvider timeProvider,
    ITenantSecretStore secretStore,
    SignatureVerifier verifier,
    IWebhookStore webhookStore,
    ILogger<WebhookIngestor> logger)
{
    private const string MalformedTenantLabel = "(malformed)";
    private const string UnstorableBody = "The body cannot be stored as JSON.";

    public async Task<IResult> HandleAsync(string providerName, string tenant, HttpContext context)
    {
        if (!WebhookProviders.TryGet(providerName, out var provider))
        {
            return TypedResults.Problem(statusCode: StatusCodes.Status404NotFound);
        }

        var request = context.Request;
        var cancellationToken = context.RequestAborted;
        var loggedTenant = TenantSlug.IsValid(tenant) ? tenant : MalformedTenantLabel;

        var maxBodyBytes = options.Value.MaxBodyBytes;
        if (await RequestBody.ReadAsync(request, maxBodyBytes, cancellationToken) is not { } body)
        {
            logger.WebhookTooLarge(loggedTenant, provider.Name, maxBodyBytes);
            return TypedResults.Problem(statusCode: StatusCodes.Status413PayloadTooLarge);
        }

        string? Header(string name) => request.Headers[name] is { Count: 1 } values ? values[0] : null;

        var now = timeProvider.GetUtcNow();
        if (await VerifyAsync(provider, tenant, Header, body, now, cancellationToken) is { } failure)
        {
            logger.WebhookRejected(loggedTenant, provider.Name, failure);
            return TypedResults.Problem(statusCode: StatusCodes.Status401Unauthorized);
        }

        switch (JsonPayload.Check(body.Span))
        {
            case JsonPayloadStatus.Malformed:
                return Unusable(tenant, provider, "The body is not valid JSON.");
            case JsonPayloadStatus.Unstorable:
                return Unusable(tenant, provider, UnstorableBody);
        }

        if (!provider.TryReadDeliveryId(Header, body.Span, out var deliveryId))
        {
            return Unusable(tenant, provider, "The delivery id is missing or malformed.");
        }

        var webhook = new IncomingWebhook(Guid.CreateVersion7(now), tenant, provider.Name, deliveryId, now, body, CurrentTraceParent());
        switch (await webhookStore.StoreAsync(webhook, cancellationToken))
        {
            case StoreOutcome.Stored:
                logger.WebhookAccepted(tenant, provider.Name, deliveryId, webhook.EventId);
                return TypedResults.Accepted((string?)null);

            case StoreOutcome.Duplicate:
                logger.WebhookDuplicate(tenant, provider.Name, deliveryId);
                return TypedResults.Ok();

            default:
                return Unusable(tenant, provider, UnstorableBody);
        }
    }

    private async Task<VerificationFailure?> VerifyAsync(
        WebhookProvider provider,
        string tenant,
        HeaderLookup headers,
        ReadOnlyMemory<byte> body,
        DateTimeOffset now,
        CancellationToken cancellationToken)
    {
        if (!TenantSlug.IsValid(tenant))
        {
            return VerificationFailure.MalformedTenant;
        }

        if (!provider.TryReadSignature(headers, out var signature))
        {
            return VerificationFailure.MalformedSignature;
        }

        if (signature.Timestamp is { } timestamp && !TimestampWindow.Contains(now, timestamp, options.Value.SignatureTolerance))
        {
            return VerificationFailure.StaleTimestamp;
        }

        var secrets = await secretStore.GetActiveSecretsAsync(tenant, provider.Name, now, cancellationToken);
        if (verifier.Verify(signature, body.Span, secrets))
        {
            return null;
        }

        return secrets.Count == 0 ? VerificationFailure.NoActiveSecret : VerificationFailure.SignatureMismatch;
    }

    private static string? CurrentTraceParent() =>
        Activity.Current is { IdFormat: ActivityIdFormat.W3C } activity ? activity.Id : null;

    private ProblemHttpResult Unusable(string tenant, WebhookProvider provider, string detail)
    {
        logger.WebhookUnusable(tenant, provider.Name, detail);
        return TypedResults.Problem(statusCode: StatusCodes.Status400BadRequest, detail: detail);
    }
}
