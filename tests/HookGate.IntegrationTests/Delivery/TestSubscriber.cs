using System.Collections.Concurrent;
using System.Net;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using HookGate.Infrastructure.Delivery;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Http;
using Microsoft.Extensions.Logging;

namespace HookGate.IntegrationTests.Delivery;

// A real HTTPS endpoint on loopback, with a certificate made for the test. Deliveries go through the Worker's own
// handler; tests trust this one certificate and allow private networks, nothing else.
internal sealed class TestSubscriber : IAsyncDisposable
{
    private readonly WebApplication _app;
    private readonly X509Certificate2 _certificate;

    private TestSubscriber(WebApplication app, X509Certificate2 certificate)
    {
        _app = app;
        _certificate = certificate;
    }

    // A status that makes the subscriber drop the connection instead of answering.
    public const int Abort = -1;

    public ConcurrentQueue<ReceivedRequest> Received { get; } = new();

    public Func<ReceivedRequest, Task<int>> Respond { get; set; } = _ => Task.FromResult(StatusCodes.Status200OK);

    public Uri Url(string path = "/hooks") => new(BaseAddress, path);

    public Uri BaseAddress { get; private set; } = null!;

    public static async Task<TestSubscriber> StartAsync()
    {
        var certificate = CreateCertificate();
        var builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
            kestrel.Listen(IPAddress.Loopback, 0, listen => listen.UseHttps(certificate)));
        var app = builder.Build();
        var subscriber = new TestSubscriber(app, certificate);
        app.Map("/{**path}", async (HttpContext context) =>
        {
            using var body = new MemoryStream();
            await context.Request.Body.CopyToAsync(body);
            var request = new ReceivedRequest(
                context.Request.Method,
                context.Request.Path,
                context.Request.Headers.ToDictionary(header => header.Key, header => header.Value.ToString(), StringComparer.OrdinalIgnoreCase),
                body.ToArray());
            subscriber.Received.Enqueue(request);
            var status = await subscriber.Respond(request);
            if (status == Abort)
            {
                context.Abort();
                return;
            }

            context.Response.StatusCode = status;
            if (context.Response.StatusCode is >= 300 and < 400)
            {
                context.Response.Headers.Location = subscriber.Url("/redirected").ToString();
            }
        });

        await app.StartAsync();
        var address = app.Services.GetRequiredService<IServer>().Features.Get<IServerAddressesFeature>()!.Addresses.Single();
        subscriber.BaseAddress = new Uri(address.Replace("127.0.0.1", "localhost", StringComparison.Ordinal));
        return subscriber;
    }

    public void Trust(IServiceCollection services) =>
        services.Configure<HttpClientFactoryOptions>(SubscriberClient.Name, options =>
            options.HttpMessageHandlerBuilderActions.Add(handlers =>
                ((SocketsHttpHandler)handlers.PrimaryHandler).SslOptions.RemoteCertificateValidationCallback =
                    (_, certificate, _, _) => certificate is not null && certificate.GetCertHashString() == _certificate.Thumbprint));

    public async Task<ReceivedRequest> WaitForRequestAsync(TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            if (Received.TryPeek(out var request))
            {
                return request;
            }

            await Task.Delay(50);
        }

        throw new TimeoutException("The subscriber received no request.");
    }

    public async ValueTask DisposeAsync()
    {
        await _app.DisposeAsync();
        _certificate.Dispose();
    }

    private static X509Certificate2 CreateCertificate()
    {
        using var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest("CN=localhost", key, HashAlgorithmName.SHA256);
        var names = new SubjectAlternativeNameBuilder();
        names.AddDnsName("localhost");
        names.AddIpAddress(IPAddress.Loopback);
        request.CertificateExtensions.Add(names.Build());
        using var certificate = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(1));

        // An ephemeral key can't serve TLS on every platform; a round trip through PKCS#12 gives it a usable one.
        return X509CertificateLoader.LoadPkcs12(certificate.Export(X509ContentType.Pkcs12), password: null);
    }
}

internal sealed record ReceivedRequest(string Method, string Path, IReadOnlyDictionary<string, string> Headers, byte[] Body);
