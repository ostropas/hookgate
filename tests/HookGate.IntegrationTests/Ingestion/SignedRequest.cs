using System.Globalization;
using System.Net.Http.Headers;
using System.Security.Cryptography;
using System.Text;

namespace HookGate.IntegrationTests.Ingestion;

internal static class SignedRequest
{
    public static HttpRequestMessage GitHub(string tenant, string secret, string? deliveryId, string body) =>
        GitHub(tenant, secret, deliveryId, Json(Encoding.UTF8.GetBytes(body)), Encoding.UTF8.GetBytes(body));

    public static HttpRequestMessage GitHub(string tenant, string secret, string? deliveryId, HttpContent content, byte[] signedBytes)
    {
        var request = new HttpRequestMessage(HttpMethod.Post, new Uri($"/webhooks/github/{tenant}", UriKind.Relative)) { Content = content };
        request.Headers.Add("X-Hub-Signature-256", "sha256=" + Hmac(secret, signedBytes));
        if (deliveryId is not null)
        {
            request.Headers.Add("X-GitHub-Delivery", deliveryId);
        }

        return request;
    }

    public static HttpRequestMessage Stripe(string tenant, string secret, string body, DateTimeOffset timestamp)
    {
        var seconds = timestamp.ToUnixTimeSeconds().ToString(CultureInfo.InvariantCulture);
        var request = new HttpRequestMessage(HttpMethod.Post, new Uri($"/webhooks/stripe/{tenant}", UriKind.Relative))
        {
            Content = Json(Encoding.UTF8.GetBytes(body)),
        };
        request.Headers.Add("Stripe-Signature", $"t={seconds},v1={Hmac(secret, Encoding.UTF8.GetBytes($"{seconds}.{body}"))}");

        return request;
    }

    private static ByteArrayContent Json(byte[] body) =>
        new(body) { Headers = { ContentType = new MediaTypeHeaderValue("application/json") } };

    private static string Hmac(string secret, byte[] signedBytes) =>
        Convert.ToHexStringLower(HMACSHA256.HashData(Encoding.UTF8.GetBytes(secret), signedBytes));
}
