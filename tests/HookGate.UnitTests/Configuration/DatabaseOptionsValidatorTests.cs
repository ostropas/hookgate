using HookGate.Api.Configuration;

namespace HookGate.UnitTests.Configuration;

public sealed class DatabaseOptionsValidatorTests
{
    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    public void Missing_connection_string_is_rejected(string value)
    {
        var result = new DatabaseOptionsValidator().Validate(name: null, new DatabaseOptions { ConnectionString = value });

        Assert.True(result.Failed);
    }
}
