namespace HookGate.Api.Ingestion;

internal static class RequestBody
{
    private const int DefaultCapacity = 4096;
    private const int MaxInitialCapacity = 16 * 1024;

    public static ValueTask<ReadOnlyMemory<byte>?> ReadAsync(HttpRequest request, int maxBytes, CancellationToken cancellationToken) =>
        request.ContentLength > maxBytes
            ? ValueTask.FromResult<ReadOnlyMemory<byte>?>(null)
            : ReadAsync(request.Body, request.ContentLength, maxBytes, cancellationToken);

    public static async ValueTask<ReadOnlyMemory<byte>?> ReadAsync(Stream body, long? declaredLength, int maxBytes, CancellationToken cancellationToken)
    {
        // The declared length is the caller's claim and arrives before the signature is checked, so it sizes the
        // buffer only up to a cap. The extra byte lets the read that finds the end of a small body not grow it,
        // and is how a body over the limit shows: the buffer never grows past the limit plus that byte.
        var buffer = new byte[(int)Math.Min(declaredLength ?? DefaultCapacity, Math.Min(MaxInitialCapacity, maxBytes)) + 1];
        var written = 0;
        while (true)
        {
            if (written == buffer.Length)
            {
                // The length is absent for chunked bodies and is only a claim otherwise, so count what arrives.
                if (written > maxBytes)
                {
                    return null;
                }

                Array.Resize(ref buffer, (int)Math.Min(buffer.Length * 2L, maxBytes + 1L));
            }

            var read = await body.ReadAsync(buffer.AsMemory(written), cancellationToken);
            if (read == 0)
            {
                return buffer.AsMemory(0, written);
            }

            written += read;
        }
    }
}
