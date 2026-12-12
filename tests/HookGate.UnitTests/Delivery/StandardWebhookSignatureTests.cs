using System.Text;
using HookGate.Core.Delivery;

namespace HookGate.UnitTests.Delivery;

public sealed class StandardWebhookSignatureTests
{
    // The example from the Standard Webhooks specification.
    private const string SpecSecret = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw";
    private const string SpecMessageId = "msg_p5jXN8AQM9LWM0D4loKWxJek";
    private const long SpecTimestamp = 1614265330;
    private const string SpecBody = """{"test": 2432232314}""";
    private const string SpecSignature = "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=";

    [Fact]
    public void The_signature_matches_the_example_of_the_specification()
    {
        Assert.True(StandardWebhookSignature.TryDecodeSecret(SpecSecret, out var key));

        var signature = StandardWebhookSignature.Sign(SpecMessageId, SpecTimestamp, Encoding.UTF8.GetBytes(SpecBody), [key]);

        Assert.Equal(SpecSignature, signature);
    }

    [Fact]
    public void During_a_rotation_the_header_carries_one_signature_per_secret()
    {
        Assert.True(StandardWebhookSignature.TryDecodeSecret(SpecSecret, out var oldKey));
        var newKey = new byte[32];

        var signature = StandardWebhookSignature.Sign(SpecMessageId, SpecTimestamp, Encoding.UTF8.GetBytes(SpecBody), [oldKey, newKey]);

        var parts = signature.Split(' ');
        Assert.Equal(2, parts.Length);
        Assert.Equal(SpecSignature, parts[0]);
        Assert.StartsWith("v1,", parts[1], StringComparison.Ordinal);
        Assert.NotEqual(parts[0], parts[1]);
    }

    [Fact]
    public void Signing_needs_one_or_two_keys()
    {
        Assert.Throws<ArgumentException>(() => StandardWebhookSignature.Sign("id", 1, "{}"u8, []));
        Assert.Throws<ArgumentException>(() => StandardWebhookSignature.Sign("id", 1, "{}"u8, [new byte[32], new byte[32], new byte[32]]));
    }

    [Theory]
    [InlineData("MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw")]
    [InlineData("whsec_")]
    [InlineData("whsec_not base64!")]
    [InlineData("whsec_AAAA")]
    [InlineData("WHSEC_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw")]
    public void A_secret_without_the_prefix_or_with_a_short_or_malformed_key_is_refused(string secret)
    {
        Assert.False(StandardWebhookSignature.TryDecodeSecret(secret, out _));
    }
}
