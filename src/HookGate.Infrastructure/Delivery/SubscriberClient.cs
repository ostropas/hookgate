using System.Diagnostics;
using System.Globalization;
using System.Net.Http.Headers;
using HookGate.Core.Delivery;
using Polly.CircuitBreaker;
using Polly.Timeout;

namespace HookGate.Infrastructure.Delivery;

internal sealed class SubscriberClient(IHttpClientFactory httpClientFactory, TimeProvider timeProvider)
{
    public const string Name = "subscribers";

    private static readonly MediaTypeHeaderValue Json = new("application/json") { CharSet = "utf-8" };

    // The response body is never read: only the status code counts, and a subscriber can't make the Worker
    // download anything. Sent without a cancellation token: once a request is on its way, its outcome is recorded.
    public async Task<SubscriberResponse> SendAsync(Uri url, string messageId, byte[] body, IReadOnlyList<byte[]> keys)
    {
        var started = Stopwatch.GetTimestamp();
        var timestamp = timeProvider.GetUtcNow().ToUnixTimeSeconds();
        using var request = new HttpRequestMessage(HttpMethod.Post, url) { Content = new ByteArrayContent(body) };
        request.Content.Headers.ContentType = Json;
        request.Headers.Add(StandardWebhookSignature.IdHeader, messageId);
        request.Headers.Add(StandardWebhookSignature.TimestampHeader, timestamp.ToString(CultureInfo.InvariantCulture));
        request.Headers.Add(StandardWebhookSignature.SignatureHeader, StandardWebhookSignature.Sign(messageId, timestamp, body, keys));

        try
        {
            using var response = await httpClientFactory.CreateClient(Name).SendAsync(request, HttpCompletionOption.ResponseHeadersRead, CancellationToken.None);
            return new SubscriberResponse((int)response.StatusCode, null, Stopwatch.GetElapsedTime(started));
        }
        catch (Exception exception) when (exception is not OutOfMemoryException)
        {
            // Every failure becomes a recorded attempt; one that escaped would repeat at each lease expiry, uncounted.
            return new SubscriberResponse(null, Describe(exception), Stopwatch.GetElapsedTime(started));
        }
    }

    public static bool IsRefused(Exception? exception) =>
        exception is SubscriberAddressRefusedException or HttpRequestException { InnerException: SubscriberAddressRefusedException };

    // Sent without a cancellation token, so a cancellation can only be a timeout.
    private static string Describe(Exception exception) => exception switch
    {
        _ when IsRefused(exception) => "The subscriber's address is not public.",
        BrokenCircuitException => "The circuit for the subscriber's host is open.",
        TimeoutRejectedException or TimeoutException or OperationCanceledException => "The subscriber did not answer in time.",
        HttpRequestException http => http.HttpRequestError switch
        {
            HttpRequestError.NameResolutionError => "The subscriber's host name could not be resolved.",
            HttpRequestError.ConnectionError => "Could not connect to the subscriber.",
            HttpRequestError.SecureConnectionError => "The TLS handshake with the subscriber failed.",
            _ => "The request to the subscriber failed.",
        },
        _ => "The request to the subscriber failed.",
    };
}
