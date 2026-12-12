using System.Text;
using HookGate.Core.Ingestion;

namespace HookGate.UnitTests.Ingestion;

public sealed class JsonPayloadTests
{
    [Theory]
    [InlineData("{}")]
    [InlineData("[1,2]")]
    [InlineData("\"text\"")]
    [InlineData("""{"a":{"b":[null,true,1.5e3]}}""")]
    [InlineData("[1e32, 1E-32, 2.5e+32, 1e00000000032]")]
    [InlineData("[123456789012345678901234567890123456789012345678901234567890]")]
    public void Any_single_json_value_with_modest_exponents_is_valid(string body)
    {
        Assert.Equal(JsonPayloadStatus.Valid, JsonPayload.Check(Encoding.UTF8.GetBytes(body)));
    }

    [Theory]
    [InlineData("")]
    [InlineData(" ")]
    [InlineData("\r\n\t ")]
    [InlineData("{")]
    [InlineData("{'a':1}")]
    [InlineData("payload=%7B%7D")]
    [InlineData("""{"a":1}{"b":2}""")]
    public void Anything_else_is_malformed(string body)
    {
        Assert.Equal(JsonPayloadStatus.Malformed, JsonPayload.Check(Encoding.UTF8.GetBytes(body)));
    }

    [Theory]
    [InlineData("[1e33]")]
    [InlineData("[1E-33]")]
    [InlineData("""{"a":{"b":[0, 1e131000]}}""")]
    [InlineData("[1e99999999999999999999999]")]
    public void A_number_whose_exponent_would_print_it_far_larger_is_unstorable(string body)
    {
        Assert.Equal(JsonPayloadStatus.Unstorable, JsonPayload.Check(Encoding.UTF8.GetBytes(body)));
    }

    [Fact]
    public void Malformed_wins_over_unstorable()
    {
        Assert.Equal(JsonPayloadStatus.Malformed, JsonPayload.Check("[1e99"u8));
    }
}
