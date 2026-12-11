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
    public void Any_single_json_value_is_well_formed(string body)
    {
        Assert.True(JsonPayload.IsWellFormed(Encoding.UTF8.GetBytes(body)));
    }

    [Theory]
    [InlineData("")]
    [InlineData(" ")]
    [InlineData("\r\n\t ")]
    [InlineData("{")]
    [InlineData("{'a':1}")]
    [InlineData("payload=%7B%7D")]
    [InlineData("""{"a":1}{"b":2}""")]
    public void Anything_else_is_not(string body)
    {
        Assert.False(JsonPayload.IsWellFormed(Encoding.UTF8.GetBytes(body)));
    }
}
