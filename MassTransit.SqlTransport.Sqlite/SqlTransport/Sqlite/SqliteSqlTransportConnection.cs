namespace MassTransit.SqlTransport.Sqlite;

using System.Threading;
using System.Threading.Tasks;
using Microsoft.Data.Sqlite;


public class SqliteSqlTransportConnection :
    ISqliteSqlTransportConnection
{
    public SqliteSqlTransportConnection(string connectionString)
    {
        Connection = new SqliteConnection(connectionString);
    }

    public SqliteConnection Connection { get; }

    public ValueTask DisposeAsync()
    {
        Connection.Dispose();

        return default;
    }

    public async Task Open(CancellationToken cancellationToken = default)
    {
        await Connection.OpenAsync(cancellationToken);
        
        // Enable WAL mode for better concurrency
        using var cmd = Connection.CreateCommand();
        cmd.CommandText = "PRAGMA journal_mode=WAL;";
        await cmd.ExecuteNonQueryAsync(cancellationToken);
    }

    public Task Close()
    {
        Connection.Close();

        return Task.CompletedTask;
    }

    public static SqliteSqlTransportConnection GetDatabaseConnection(SqlTransportOptions options)
    {
        var builder = CreateBuilder(options);

        return new SqliteSqlTransportConnection(builder.ToString());
    }

    public static SqliteConnectionStringBuilder CreateBuilder(SqlTransportOptions options)
    {
        var builder = new SqliteConnectionStringBuilder(options.ConnectionString);

        // SQLite specific settings
        if (!string.IsNullOrWhiteSpace(options.Database))
            builder.DataSource = options.Database;
        else if (!string.IsNullOrWhiteSpace(builder.DataSource))
            options.Database = builder.DataSource;

        // Set default database if not specified
        if (string.IsNullOrWhiteSpace(builder.DataSource))
            builder.DataSource = "masstransit.db";

        // SQLite uses schemas differently, set default
        if (string.IsNullOrWhiteSpace(options.Schema))
            options.Schema = "transport";

        if (string.IsNullOrWhiteSpace(options.Role))
            options.Role = "transport";

        // Enable shared cache for better concurrency
        builder.Cache = SqliteCacheMode.Shared;

        return builder;
    }
}
