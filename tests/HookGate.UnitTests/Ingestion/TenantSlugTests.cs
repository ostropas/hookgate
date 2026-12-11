using HookGate.Core.Ingestion;

namespace HookGate.UnitTests.Ingestion;

public sealed class TenantSlugTests
{
    [Theory]
    [InlineData("acme")]
    [InlineData("a")]
    [InlineData("acme-eu-1")]
    [InlineData("0day")]
    public void Lowercase_letters_digits_and_inner_hyphens_are_valid(string slug)
    {
        Assert.True(TenantSlug.IsValid(slug));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("Acme")]
    [InlineData("-acme")]
    [InlineData("acme_1")]
    [InlineData("acme.io")]
    [InlineData("acme 1")]
    [InlineData("акме")]
    public void Anything_else_is_invalid(string? slug)
    {
        Assert.False(TenantSlug.IsValid(slug));
    }

    [Fact]
    public void Length_is_limited_to_the_column_size()
    {
        Assert.True(TenantSlug.IsValid(new string('a', TenantSlug.MaxLength)));
        Assert.False(TenantSlug.IsValid(new string('a', TenantSlug.MaxLength + 1)));
    }
}
