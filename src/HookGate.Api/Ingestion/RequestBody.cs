using System.Buffers;

namespace HookGate.Api.Ingestion;

internal static class RequestBody
{
    private const int DefaultCapacity = 4096;
    private const int MaxInitialCapacity = 16 * 1024;

    public static async ValueTask<ReadOnlyMemory<byte>?> ReadAsync(HttpRequest request, int maxBytes, CancellationToken cancellationToken)
    {
        if (request.ContentLength > maxBytes)
        {
            return null;
        }

        // Content-Length is the caller's claim and arrives before the signature is checked, so it sizes the
        // buffer only up to a cap. The extra byte lets the read that finds the end of a small body not grow it.
        var buffer = new ArrayBufferWriter<byte>((int)Math.Min(request.ContentLength ?? DefaultCapacity, MaxInitialCapacity) + 1);
        while (true)
        {
            var read = await request.Body.ReadAsync(buffer.GetMemory(), cancellationToken);
            if (read == 0)
            {
                return buffer.WrittenMemory;
            }

            buffer.Advance(read);

            // Content-Length is absent for chunked bodies and is only a claim otherwise, so count what arrives.
            if (buffer.WrittenCount > maxBytes)
            {
                return null;
            }
        }
    }
}
