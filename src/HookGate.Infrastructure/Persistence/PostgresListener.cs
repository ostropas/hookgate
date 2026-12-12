using Npgsql;

namespace HookGate.Infrastructure.Persistence;

// Keeps one pooled connection for as long as it listens, so the pool has one fewer for queries; after an error the
// next call opens a new one.
public sealed class PostgresListener(NpgsqlDataSource dataSource, string channel) : IAsyncDisposable
{
    private NpgsqlConnection? _connection;

    public async Task ListenAsync(CancellationToken cancellationToken)
    {
        if (_connection is not null)
        {
            return;
        }

        var connection = await dataSource.OpenConnectionAsync(cancellationToken);
        try
        {
            // A channel name is an identifier and cannot be a parameter; it comes from a constant, never from input.
            await using var listen = new NpgsqlCommand($"LISTEN \"{channel}\"", connection);
            await listen.ExecuteNonQueryAsync(cancellationToken);
            _connection = connection;
        }
        catch
        {
            await connection.DisposeAsync();
            throw;
        }
    }

    // True when a notification arrived; one that came while nobody was waiting is returned by the next call.
    public async Task<bool> WaitAsync(TimeSpan timeout, CancellationToken cancellationToken)
    {
        await ListenAsync(cancellationToken);
        try
        {
            return await _connection!.WaitAsync(timeout, cancellationToken);
        }
        catch (Exception exception) when (exception is not OperationCanceledException)
        {
            await DisposeAsync();
            throw;
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_connection is { } connection)
        {
            _connection = null;
            await connection.DisposeAsync();
        }
    }
}
