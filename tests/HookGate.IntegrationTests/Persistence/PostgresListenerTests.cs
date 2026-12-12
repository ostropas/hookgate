using HookGate.Infrastructure.Persistence;
using HookGate.IntegrationTests.Infrastructure;
using Npgsql;

namespace HookGate.IntegrationTests.Persistence;

public sealed class PostgresListenerTests(PostgresFixture postgres)
{
    [Fact]
    public async Task A_notification_sent_while_nobody_waits_is_returned_by_the_next_wait()
    {
        var channel = $"test_{Guid.NewGuid():n}";
        await using var listener = new PostgresListener(postgres.DataSource, channel);
        await listener.ListenAsync(TestContext.Current.CancellationToken);

        await NotifyAsync(channel);

        Assert.True(await listener.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken));
        Assert.False(await listener.WaitAsync(TimeSpan.FromMilliseconds(100), TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task After_its_connection_is_killed_the_listener_listens_again_on_a_new_one()
    {
        var channel = $"test_{Guid.NewGuid():n}";
        await using var listener = new PostgresListener(postgres.DataSource, channel);
        await listener.ListenAsync(TestContext.Current.CancellationToken);

        await using (var kill = postgres.DataSource.CreateCommand(
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query = $1"))
        {
            kill.Parameters.Add(new NpgsqlParameter { Value = $"LISTEN \"{channel}\"" });
            Assert.True((bool)(await kill.ExecuteScalarAsync(TestContext.Current.CancellationToken))!);
        }

        await Assert.ThrowsAnyAsync<NpgsqlException>(() => listener.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken));

        await listener.ListenAsync(TestContext.Current.CancellationToken);
        await NotifyAsync(channel);
        Assert.True(await listener.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken));
    }

    private async Task NotifyAsync(string channel)
    {
        await using var notify = postgres.DataSource.CreateCommand("SELECT pg_notify($1, '')");
        notify.Parameters.Add(new NpgsqlParameter { Value = channel });
        await notify.ExecuteNonQueryAsync(TestContext.Current.CancellationToken);
    }
}
