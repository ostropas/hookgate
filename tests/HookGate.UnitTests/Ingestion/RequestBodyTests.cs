using HookGate.Api.Ingestion;

namespace HookGate.UnitTests.Ingestion;

public sealed class RequestBodyTests
{
    // Not a multiple of the initial capacity, so a buffer that only doubles would overshoot it.
    private const int MaxBytes = 100_000;

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(5_000)]
    [InlineData(MaxBytes)]
    public async Task A_body_within_the_limit_is_returned_whole(int length)
    {
        var bytes = Bytes(length);
        await using var stream = new NetworkLikeStream(bytes);

        var body = await RequestBody.ReadAsync(stream, declaredLength: null, MaxBytes, TestContext.Current.CancellationToken);

        Assert.NotNull(body);
        Assert.True(body.Value.Span.SequenceEqual(bytes));
        Assert.InRange(stream.MostRoomOffered, 0, MaxBytes + 1);
    }

    [Theory]
    [InlineData(null, MaxBytes + 1)]
    [InlineData(null, MaxBytes * 4)]
    [InlineData(10L, MaxBytes * 4)]
    [InlineData((long)MaxBytes, MaxBytes + 1)]
    public async Task A_body_over_the_limit_is_refused_after_buffering_the_limit_and_one_byte_whatever_length_it_declared(long? declaredLength, int length)
    {
        await using var stream = new NetworkLikeStream(Bytes(length));

        var body = await RequestBody.ReadAsync(stream, declaredLength, MaxBytes, TestContext.Current.CancellationToken);

        Assert.Null(body);
        Assert.Equal(MaxBytes + 1, stream.MostRoomOffered);
    }

    private static byte[] Bytes(int length) => [.. Enumerable.Range(0, length).Select(index => (byte)index)];

    private sealed class NetworkLikeStream(byte[] bytes) : MemoryStream(bytes)
    {
        private const int SegmentSize = 1_500;

        public long MostRoomOffered { get; private set; }

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
        {
            MostRoomOffered = Math.Max(MostRoomOffered, Position + buffer.Length);
            return base.ReadAsync(buffer[..Math.Min(buffer.Length, SegmentSize)], cancellationToken);
        }
    }
}
