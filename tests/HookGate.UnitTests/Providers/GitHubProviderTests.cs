using HookGate.Core.Providers;

namespace HookGate.UnitTests.Providers;

public sealed class GitHubProviderTests
{
    private const string Digest = "757107ea0eb2509fc211221cce984b8a37570b6d7586c22c46f4379c8b043e17";

    private readonly GitHubProvider _provider = new();

    [Fact]
    public void Signature_is_read_from_the_sha256_header()
    {
        var read = _provider.TryReadSignature(Headers.Of((GitHubProvider.SignatureHeader, $"sha256={Digest}")), out var signature);

        Assert.True(read);
        Assert.Equal(Digest, Convert.ToHexStringLower(Assert.Single(signature!.Candidates).Span));
        Assert.True(signature.SignedPrefix.IsEmpty);
        Assert.Null(signature.Timestamp);
    }

    [Theory]
    [InlineData("")]
    [InlineData(Digest)]
    [InlineData("sha1=" + Digest)]
    [InlineData("sha256=")]
    [InlineData("sha256=757107ea")]
    [InlineData("sha256=" + Digest + "00")]
    [InlineData("sha256=zz7107ea0eb2509fc211221cce984b8a37570b6d7586c22c46f4379c8b043e17")]
    public void Malformed_signature_header_is_rejected(string header)
    {
        Assert.False(_provider.TryReadSignature(Headers.Of((GitHubProvider.SignatureHeader, header)), out _));
    }

    [Fact]
    public void Missing_signature_header_is_rejected()
    {
        Assert.False(_provider.TryReadSignature(Headers.None, out _));
    }

    [Fact]
    public void Delivery_id_is_read_from_its_header()
    {
        var headers = Headers.Of((GitHubProvider.DeliveryHeader, "72d3162e-cc78-11e3-81ab-4c9367dc0958"));

        Assert.True(_provider.TryReadDeliveryId(headers, body: default, out var deliveryId));
        Assert.Equal("72d3162e-cc78-11e3-81ab-4c9367dc0958", deliveryId);
    }

    [Theory]
    [InlineData("")]
    [InlineData("two words")]
    [InlineData("tab\tseparated")]
    public void Unusable_delivery_id_is_rejected(string value)
    {
        Assert.False(_provider.TryReadDeliveryId(Headers.Of((GitHubProvider.DeliveryHeader, value)), body: default, out _));
    }

    [Fact]
    public void Delivery_id_longer_than_the_column_is_rejected()
    {
        var headers = Headers.Of((GitHubProvider.DeliveryHeader, new string('a', DeliveryId.MaxLength + 1)));

        Assert.False(_provider.TryReadDeliveryId(headers, body: default, out _));
        Assert.False(_provider.TryReadDeliveryId(Headers.None, body: default, out _));
    }
}
