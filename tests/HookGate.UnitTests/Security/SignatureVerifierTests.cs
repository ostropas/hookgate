using System.Security.Cryptography;
using System.Text;
using HookGate.Core.Providers;
using HookGate.Core.Security;

namespace HookGate.UnitTests.Security;

public sealed class SignatureVerifierTests
{
    private const string Body = """{"action":"opened"}""";

    private readonly SignatureVerifier _verifier = new();

    [Fact]
    public void The_example_from_the_github_documentation_verifies()
    {
        var signature = new WebhookSignature(
            ReadOnlyMemory<byte>.Empty,
            [Convert.FromHexString("757107ea0eb2509fc211221cce984b8a37570b6d7586c22c46f4379c8b043e17")],
            Timestamp: null);

        Assert.True(_verifier.Verify(signature, "Hello, World!"u8, [Key("It's a Secret to Everybody")]));
    }

    [Fact]
    public void A_signature_made_with_either_active_secret_is_accepted()
    {
        IReadOnlyList<ReadOnlyMemory<byte>> secrets = [Key("new"), Key("old")];

        Assert.True(_verifier.Verify(Sign("new", Body), Utf8(Body), secrets));
        Assert.True(_verifier.Verify(Sign("old", Body), Utf8(Body), secrets));
    }

    [Fact]
    public void A_signature_made_with_another_secret_is_rejected()
    {
        Assert.False(_verifier.Verify(Sign("other", Body), Utf8(Body), [Key("new"), Key("old")]));
    }

    [Fact]
    public void A_changed_body_is_rejected()
    {
        Assert.False(_verifier.Verify(Sign("new", Body), Utf8("""{"action":"closed"}"""), [Key("new")]));
    }

    [Fact]
    public void Nothing_verifies_without_secrets()
    {
        Assert.False(_verifier.Verify(Sign("new", Body), Utf8(Body), []));
    }

    [Fact]
    public void A_secret_beyond_the_two_active_ones_is_ignored()
    {
        Assert.False(_verifier.Verify(Sign("third", Body), Utf8(Body), [Key("first"), Key("second"), Key("third")]));
    }

    [Fact]
    public void The_signed_prefix_is_part_of_the_signed_content()
    {
        var signed = Sign("new", Body, prefix: "1765447200.");
        var replayedWithNewTimestamp = signed with { SignedPrefix = Utf8("1765447999.").ToArray() };

        Assert.True(_verifier.Verify(signed, Utf8(Body), [Key("new")]));
        Assert.False(_verifier.Verify(replayedWithNewTimestamp, Utf8(Body), [Key("new")]));
    }

    [Fact]
    public void Any_candidate_signature_may_match()
    {
        var signed = Sign("new", Body);
        var withStaleCandidate = signed with { Candidates = [Sign("retired", Body).Candidates[0], signed.Candidates[0]] };

        Assert.True(_verifier.Verify(withStaleCandidate, Utf8(Body), [Key("new")]));
    }

    [Fact]
    public void A_truncated_signature_is_rejected()
    {
        var signed = Sign("new", Body);
        var truncated = signed with { Candidates = [signed.Candidates[0][..^1]] };

        Assert.False(_verifier.Verify(truncated, Utf8(Body), [Key("new")]));
    }

    private static WebhookSignature Sign(string secret, string body, string prefix = "") =>
        new(Utf8(prefix).ToArray(), [HMACSHA256.HashData(Utf8(secret), Utf8(prefix + body))], Timestamp: null);

    private static ReadOnlyMemory<byte> Key(string secret) => Encoding.UTF8.GetBytes(secret);

    private static ReadOnlySpan<byte> Utf8(string value) => Encoding.UTF8.GetBytes(value);
}
