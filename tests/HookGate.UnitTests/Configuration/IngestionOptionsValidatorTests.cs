using HookGate.Api.Configuration;

namespace HookGate.UnitTests.Configuration;

public sealed class IngestionOptionsValidatorTests
{
    private readonly IngestionOptionsValidator _validator = new();

    [Fact]
    public void Defaults_are_valid()
    {
        var result = _validator.Validate(name: null, new IngestionOptions());

        Assert.True(result.Succeeded, result.FailureMessage);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(10)]
    [InlineData(7200)]
    public void Tolerance_outside_30s_to_1h_is_rejected(int seconds)
    {
        var options = new IngestionOptions { SignatureTolerance = TimeSpan.FromSeconds(seconds) };

        var result = _validator.Validate(name: null, options);

        Assert.True(result.Failed);
        Assert.Contains(nameof(IngestionOptions.SignatureTolerance), result.FailureMessage, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(512)]
    [InlineData(20 * 1024 * 1024)]
    public void Body_limit_outside_1KiB_to_10MiB_is_rejected(int bytes)
    {
        var options = new IngestionOptions { MaxBodyBytes = bytes };

        var result = _validator.Validate(name: null, options);

        Assert.True(result.Failed);
        Assert.Contains(nameof(IngestionOptions.MaxBodyBytes), result.FailureMessage, StringComparison.Ordinal);
    }
}
