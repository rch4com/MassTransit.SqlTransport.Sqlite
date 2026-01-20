namespace MassTransit.SqlTransport.Sqlite;

using System;
using System.Data;
using System.Threading;
using System.Threading.Tasks;
using Configuration;
using Dapper;
using Logging;
using MassTransit.Middleware;
using Microsoft.Data.Sqlite;
using RetryPolicies;
using Transports;
using Util;


public class SqliteDbConnectionContext :
    BasePipeContext,
    ConnectionContext,
    IAsyncDisposable
{
    readonly TaskExecutor _executor;
    readonly ISqlHostConfiguration _hostConfiguration;
    readonly SqliteSqlHostSettings _hostSettings;
    readonly IRetryPolicy _retryPolicy;

    static SqliteDbConnectionContext()
    {
        DefaultTypeMap.MatchNamesWithUnderscores = true;
    }

    public SqliteDbConnectionContext(ISqlHostConfiguration hostConfiguration, ITransportSupervisor<ConnectionContext> supervisor)
        : base(supervisor.Stopped)
    {
        _hostConfiguration = hostConfiguration;

        _hostSettings = hostConfiguration.Settings as SqliteSqlHostSettings
            ?? throw new ConfigurationException("The host settings were not of the expected type");

        _retryPolicy = Retry.CreatePolicy(x => x.Immediate(10).Handle<SqliteException>(ex => IsTransient(ex)));

        Topology = hostConfiguration.Topology;

        // Maintenance agent is optional - can be enabled if needed
        // if (_hostSettings.MaintenanceEnabled)
        //     supervisor.AddConsumeAgent(new MaintenanceAgent(this, hostConfiguration));

        _executor = new TaskExecutor(hostConfiguration.Settings.ConnectionLimit);
    }

    public ISqlBusTopology Topology { get; }

    public IsolationLevel IsolationLevel => _hostSettings.IsolationLevel;

    public Uri HostAddress => _hostConfiguration.HostAddress;

    public string? Schema => _hostSettings.Schema;

    public ClientContext CreateClientContext(CancellationToken cancellationToken)
    {
        return new SqliteClientContext(this, cancellationToken);
    }

    async Task<ISqlTransportConnection> ConnectionContext.CreateConnection(CancellationToken cancellationToken)
    {
        return await CreateConnection(cancellationToken).ConfigureAwait(false);
    }

    public Task<T> Query<T>(Func<IDbConnection, IDbTransaction, Task<T>> callback, CancellationToken cancellationToken)
    {
        return _executor.Run(async () =>
        {
            return await _retryPolicy.Retry(async () =>
            {
                await using var connection = await CreateConnection(cancellationToken).ConfigureAwait(false);

            #if NET6_0_OR_GREATER || NETSTANDARD2_1_OR_GREATER
                await using var transaction = await connection.Connection.BeginTransactionAsync(_hostSettings.IsolationLevel, cancellationToken)
                    .ConfigureAwait(false);
            #else
                using var transaction = connection.Connection.BeginTransaction(_hostSettings.IsolationLevel);
            #endif

                try
                {
                    var result = await callback(connection.Connection, transaction).ConfigureAwait(false);

                #if NET6_0_OR_GREATER || NETSTANDARD2_1_OR_GREATER
                    await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                #else
                    transaction.Commit();
                #endif

                    return result;
                }
                catch (Exception)
                {
                #if NET6_0_OR_GREATER || NETSTANDARD2_1_OR_GREATER
                    await transaction.RollbackAsync(cancellationToken).ConfigureAwait(false);
                #else
                    transaction.Rollback();
                #endif
                    throw;
                }
            }, false, cancellationToken).ConfigureAwait(false);
        }, cancellationToken);
    }

    public Task DelayUntilMessageReady(long queueId, TimeSpan timeout, CancellationToken cancellationToken)
    {
        async Task WaitAsync()
        {
            var delayTask = Task.Delay(timeout, cancellationToken);
            await Task.WhenAny(delayTask).ConfigureAwait(false);
        }

        return WaitAsync();
    }

    public async ValueTask DisposeAsync()
    {
        TransportLogMessages.DisconnectedHost(_hostConfiguration.HostAddress.ToString());
    }

    public async Task<ISqliteSqlTransportConnection> CreateConnection(CancellationToken cancellationToken)
    {
        var connection = new SqliteSqlTransportConnection(_hostSettings.GetConnectionString());

        await connection.Open(cancellationToken).ConfigureAwait(false);

        return connection;
    }

    bool IsTransient(SqliteException exception)
    {
        // SQLite specific transient error codes
        return exception.SqliteErrorCode switch
        {
            // Database is locked
            5 => true, // SQLITE_BUSY
            6 => true, // SQLITE_LOCKED
            // I/O errors
            10 => true, // SQLITE_IOERR
            // Disk full or other temporary issues
            13 => true, // SQLITE_FULL
            // Retry on busy timeout
            261 => true, // SQLITE_BUSY_RECOVERY
            262 => true, // SQLITE_LOCKED_SHAREDCACHE
            _ => false
        };
    }
}
