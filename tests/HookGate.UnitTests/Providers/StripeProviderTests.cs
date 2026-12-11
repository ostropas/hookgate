using System.Text;
using HookGate.Core.Providers;

namespace HookGate.UnitTests.Providers;

public sealed class StripeProviderTests
{
    private const string Digest = "5257a869e7ecebeda32affa62cdca3fa51cad7e77a0e56ff536d0ce8e108d8bd";
    private const string OtherDigest = "757107ea0eb2509fc211221cce984b8a37570b6d7586c22c46f4379c8b043e17";

    private readonly StripeProvider _provider = new();

    [Fact]
    public void Timestamp_and_v1_signatures_are_read_and_other_schemes_ignored()
    {
        var header = $"t=1765447200,v1={Digest},v1={OtherDigest},v0=ignored";

        var read = _provider.TryReadSignature(Headers.Of((StripeProvider.SignatureHeader, header)), out var signature);

        Assert.True(read);
        Assert.Equal(DateTimeOffset.FromUnixTimeSeconds(1765447200), signature!.Timestamp);
        Assert.Equal([Digest, OtherDigest], signature.Candidates.Select(candidate => Convert.ToHexStringLower(candidate.Span)));
    }

    [Fact]
    public void Signed_content_starts_with_the_timestamp_as_written()
    {
        var header = $"t=01765447200,v1={Digest}";

        Assert.True(_provider.TryReadSignature(Headers.Of((StripeProvider.SignatureHeader, header)), out var signature));
        Assert.Equal("01765447200.", Encoding.ASCII.GetString(signature!.SignedPrefix.Span));
    }

    [Theory]
    [InlineData("")]
    [InlineData("v1=" + Digest)]
    [InlineData("t=1765447200")]
    [InlineData("t=1765447200,v0=" + Digest)]
    [InlineData("t=,v1=" + Digest)]
    [InlineData("t=soon,v1=" + Digest)]
    [InlineData("t=-1765447200,v1=" + Digest)]
    [InlineData("t=999999999999,v1=" + Digest)]
    [InlineData("t=1765447200000,v1=" + Digest)]
    [InlineData("t=1765447200,t=1765447201,v1=" + Digest)]
    [InlineData("t=1765447200,v1=abc")]
    [InlineData("t=1765447200,v1=" + Digest + ",garbage")]
    [InlineData("t=1765447200,v1=" + Digest + ",v1=" + Digest + ",v1=" + Digest + ",v1=" + Digest + ",v1=" + Digest)]
    public void Malformed_signature_header_is_rejected(string header)
    {
        Assert.False(_provider.TryReadSignature(Headers.Of((StripeProvider.SignatureHeader, header)), out _));
    }

    [Fact]
    public void Missing_signature_header_is_rejected()
    {
        Assert.False(_provider.TryReadSignature(Headers.None, out _));
    }

    [Fact]
    public void Delivery_id_is_the_top_level_event_id()
    {
        var body = """{"object":"event","data":{"object":{"id":"pi_nested"}},"id":"evt_1NG8Du2eZvKYlo2CUI79vXWy","type":"payment_intent.succeeded"}"""u8;

        Assert.True(_provider.TryReadDeliveryId(Headers.None, body, out var deliveryId));
        Assert.Equal("evt_1NG8Du2eZvKYlo2CUI79vXWy", deliveryId);
    }

    [Theory]
    [InlineData("""{"object":"event"}""")]
    [InlineData("""{"id":42}""")]
    [InlineData("""{"id":""}""")]
    [InlineData("""{"id":"evt 1"}""")]
    [InlineData("""{"data":{"id":"evt_nested"}}""")]
    [InlineData("""["evt_1"]""")]
    [InlineData("")]
    public void Body_without_a_usable_event_id_is_rejected(string body)
    {
        Assert.False(_provider.TryReadDeliveryId(Headers.None, Encoding.UTF8.GetBytes(body), out _));
    }
}
