using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;

namespace HookGate.Infrastructure.Persistence;

// Used only by dotnet-ef, so migrations can be scaffolded without starting the API or a database.
internal sealed class DesignTimeDbContextFactory : IDesignTimeDbContextFactory<HookGateDbContext>
{
    public HookGateDbContext CreateDbContext(string[] args) =>
        new(new DbContextOptionsBuilder<HookGateDbContext>().UseNpgsql("Host=localhost;Database=hookgate").Options);
}
