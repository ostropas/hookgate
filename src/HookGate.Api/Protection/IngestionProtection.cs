using System.Globalization;
using System.Net.Sockets;
using System.Threading.RateLimiting;
using HookGate.Api.Configuration;
using Microsoft.AspNetCore.HttpOverrides;
using Microsoft.AspNetCore.RateLimiting;
using Microsoft.Extensions.Options;

namespace HookGate.Api.Protection;

// Ingestion looks up the tenant's secrets before it can tell a forged request from a real one, so every request
// costs a PostgreSQL query. Both limits apply before the body is read or the database is touched.
internal static class IngestionProtection
{
    private const string IngestionPath = "/webhooks";

    public static IServiceCollection AddIngestionProtection(this IServiceCollection services)
    {
        services.AddOptions<ForwardedHeadersOptions>()
            .Configure<IOptions<ForwardedHeadersSettings>>((options, settings) =>
            {
                options.ForwardLimit = 1;
                options.KnownProxies.Clear();
                options.KnownIPNetworks.Clear();
                foreach (var network in settings.Value.Networks)
                {
                    options.KnownIPNetworks.Add(network);
                }

                // With both lists empty the middleware believes every caller, so no known network means no forwarding.
                options.ForwardedHeaders = options.KnownIPNetworks.Count > 0 ? ForwardedHeaders.XForwardedFor : ForwardedHeaders.None;
            });

        services.AddOptions<RateLimiterOptions>()
            .Configure<IOptions<RateLimitOptions>>((options, settings) =>
            {
                var limits = settings.Value;
                options.RejectionStatusCode = StatusCodes.Status429TooManyRequests;
                // Concurrency first: a token bucket's token is not given back when a later limiter refuses, so a request
                // queued for a slot would otherwise pay twice. A refused concurrency permit costs nothing.
                options.GlobalLimiter = PartitionedRateLimiter.CreateChained(
                    PartitionedRateLimiter.Create<HttpContext, string>(context => IsIngestion(context)
                        ? RateLimitPartition.GetConcurrencyLimiter(IngestionPath, _ => new ConcurrencyLimiterOptions
                        {
                            PermitLimit = limits.ConcurrentRequests,
                            QueueLimit = limits.QueueLimit,
                            QueueProcessingOrder = QueueProcessingOrder.OldestFirst,
                        })
                        : RateLimitPartition.GetNoLimiter(string.Empty)),
                    PartitionedRateLimiter.Create<HttpContext, string>(context => IsIngestion(context)
                        ? RateLimitPartition.GetTokenBucketLimiter(ClientKey(context), _ => new TokenBucketRateLimiterOptions
                        {
                            TokenLimit = limits.Burst,
                            TokensPerPeriod = limits.PermitsPerSecond,
                            ReplenishmentPeriod = TimeSpan.FromSeconds(1),
                            QueueLimit = 0,
                            AutoReplenishment = true,
                        })
                        : RateLimitPartition.GetNoLimiter(string.Empty)));
                options.OnRejected = RejectAsync;
            });
        services.AddRateLimiter(_ => { });

        return services;
    }

    public static IApplicationBuilder UseIngestionProtection(this IApplicationBuilder app) =>
        app.UseForwardedHeaders().UseRateLimiter();

    private static bool IsIngestion(HttpContext context) =>
        context.Request.Path.StartsWithSegments(IngestionPath, StringComparison.OrdinalIgnoreCase);

    // Without a trusted proxy this is the connection's address; behind one, the address the proxy saw. One IPv6 host
    // usually holds a whole /64, so IPv6 clients are counted by that prefix.
    private static string ClientKey(HttpContext context)
    {
        var address = context.Connection.RemoteIpAddress;
        if (address is null)
        {
            return "unknown";
        }

        if (address.IsIPv4MappedToIPv6)
        {
            address = address.MapToIPv4();
        }

        return address.AddressFamily == AddressFamily.InterNetworkV6
            ? new System.Net.IPNetwork(address, 64).ToString()
            : address.ToString();
    }

    private static async ValueTask RejectAsync(OnRejectedContext rejected, CancellationToken cancellationToken)
    {
        var context = rejected.HttpContext;
        var retryAfter = rejected.Lease.TryGetMetadata(MetadataName.RetryAfter, out var wait) && wait > TimeSpan.Zero
            ? (int)Math.Ceiling(wait.TotalSeconds)
            : 1;
        context.Response.Headers.RetryAfter = retryAfter.ToString(CultureInfo.InvariantCulture);
        var logger = context.RequestServices.GetRequiredService<ILoggerFactory>().CreateLogger(typeof(IngestionProtection));
        if (logger.IsEnabled(LogLevel.Debug))
        {
            logger.IngestionRateLimited(ClientKey(context));
        }

        // TryWriteAsync: a client that accepts no JSON gets the status without a body instead of a 500.
        await context.RequestServices.GetRequiredService<IProblemDetailsService>().TryWriteAsync(new ProblemDetailsContext
        {
            HttpContext = context,
            ProblemDetails = { Status = StatusCodes.Status429TooManyRequests },
        });
    }
}
