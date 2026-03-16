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
using Microsoft.Extensions.Logging;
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
        
        // SQLite TEXT를 Guid로 변환하기 위한 TypeHandler 등록
        SqlMapper.AddTypeHandler(new GuidTypeHandler());
        SqlMapper.AddTypeHandler(new NullableGuidTypeHandler());
        
        // SQLite TEXT를 DateTimeOffset으로 변환하기 위한 TypeHandler 등록
        SqlMapper.AddTypeHandler(new DateTimeOffsetTypeHandler());
        SqlMapper.AddTypeHandler(new NullableDateTimeOffsetTypeHandler());
        
        // SQLite TEXT를 Uri로 변환하기 위한 TypeHandler 등록
        SqlMapper.AddTypeHandler(new UriTypeHandler());
    }
    
    /// <summary>
    /// SQLite TEXT 값을 Guid로 변환하는 Dapper TypeHandler
    /// </summary>
    class GuidTypeHandler : SqlMapper.TypeHandler<Guid>
    {
        public override void SetValue(IDbDataParameter parameter, Guid value)
        {
            parameter.Value = value.ToString();
        }

        public override Guid Parse(object value)
        {
            if (value == null || value == DBNull.Value)
                return Guid.Empty;
            
            if (value is Guid guid)
                return guid;
            
            if (value is string str && Guid.TryParse(str, out var parsed))
                return parsed;
            
            if (value is byte[] bytes && bytes.Length == 16)
                return new Guid(bytes);
            
            return Guid.Empty;
        }
    }
    
    /// <summary>
    /// SQLite TEXT 값을 Guid?로 변환하는 Dapper TypeHandler
    /// </summary>
    class NullableGuidTypeHandler : SqlMapper.TypeHandler<Guid?>
    {
        public override void SetValue(IDbDataParameter parameter, Guid? value)
        {
            parameter.Value = value?.ToString() ?? (object)DBNull.Value;
        }

        public override Guid? Parse(object value)
        {
            if (value == null || value == DBNull.Value)
                return null;
            
            if (value is Guid guid)
                return guid;
            
            if (value is string str)
            {
                if (string.IsNullOrEmpty(str))
                    return null;
                if (Guid.TryParse(str, out var parsed))
                    return parsed;
            }
            
            if (value is byte[] bytes && bytes.Length == 16)
                return new Guid(bytes);
            
            return null;
        }
    }
    
    /// <summary>
    /// SQLite TEXT 값을 DateTimeOffset으로 변환하는 Dapper TypeHandler
    /// </summary>
    class DateTimeOffsetTypeHandler : SqlMapper.TypeHandler<DateTimeOffset>
    {
        public override void SetValue(IDbDataParameter parameter, DateTimeOffset value)
        {
            parameter.Value = value.ToString("O"); // ISO 8601 format
        }

        public override DateTimeOffset Parse(object value)
        {
            if (value == null || value == DBNull.Value)
                return DateTimeOffset.MinValue;
            
            if (value is DateTimeOffset dto)
                return dto;
            
            if (value is DateTime dt)
                return new DateTimeOffset(dt, TimeSpan.Zero);
            
            if (value is string str && DateTimeOffset.TryParse(str, out var parsed))
                return parsed;
            
            return DateTimeOffset.MinValue;
        }
    }
    
    /// <summary>
    /// SQLite TEXT 값을 DateTimeOffset?로 변환하는 Dapper TypeHandler
    /// </summary>
    class NullableDateTimeOffsetTypeHandler : SqlMapper.TypeHandler<DateTimeOffset?>
    {
        public override void SetValue(IDbDataParameter parameter, DateTimeOffset? value)
        {
            parameter.Value = value?.ToString("O") ?? (object)DBNull.Value;
        }

        public override DateTimeOffset? Parse(object value)
        {
            if (value == null || value == DBNull.Value)
                return null;
            
            if (value is DateTimeOffset dto)
                return dto;
            
            if (value is DateTime dt)
                return new DateTimeOffset(dt, TimeSpan.Zero);
            
            if (value is string str)
            {
                if (string.IsNullOrEmpty(str))
                    return null;
                if (DateTimeOffset.TryParse(str, out var parsed))
                    return parsed;
            }
            
            return null;
        }
    }
    
    /// <summary>
    /// SQLite TEXT 값을 Uri로 변환하는 Dapper TypeHandler
    /// </summary>
    class UriTypeHandler : SqlMapper.TypeHandler<Uri?>
    {
        public override void SetValue(IDbDataParameter parameter, Uri? value)
        {
            parameter.Value = value?.ToString() ?? (object)DBNull.Value;
        }

        public override Uri? Parse(object value)
        {
            if (value == null || value == DBNull.Value)
                return null;
            
            if (value is Uri uri)
                return uri;
            
            if (value is string str)
            {
                if (string.IsNullOrWhiteSpace(str))
                    return null;
                try
                {
                    return new Uri(str);
                }
                catch (FormatException)
                {
                    return null;
                }
            }
            
            return null;
        }
    }

    public SqliteDbConnectionContext(ISqlHostConfiguration hostConfiguration, ITransportSupervisor<ConnectionContext> supervisor)
        : base(supervisor.Stopped)
    {
        _hostConfiguration = hostConfiguration;

        _hostSettings = hostConfiguration.Settings as SqliteSqlHostSettings
            ?? throw new ConfigurationException("The host settings were not of the expected type");

        _retryPolicy = Retry.CreatePolicy(x => x.Intervals(50, 100, 200, 500, 1000).Handle<SqliteException>(ex => IsTransient(ex)));

        Topology = hostConfiguration.Topology;

        // Maintenance agent is optional - can be enabled if needed
        // if (_hostSettings.MaintenanceEnabled)
        //     supervisor.AddConsumeAgent(new MaintenanceAgent(this, hostConfiguration));

        _executor = new TaskExecutor(hostConfiguration.Settings.ConnectionLimit);
    }

    public ISqlBusTopology Topology { get; }

    public IsolationLevel IsolationLevel => _hostSettings.IsolationLevel;

    public Uri HostAddress => _hostConfiguration.HostAddress;

    public string? Schema => _hostSettings.Schema ?? "transport";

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
                catch (Exception ex)
                {
                    LogContext.Error?.Log(ex, "[SqliteDbConnectionContext] Query failed: {Message}", ex.Message);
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
        return Task.Delay(timeout, cancellationToken);
    }

    public ValueTask DisposeAsync()
    {
        TransportLogMessages.DisconnectedHost(_hostConfiguration.HostAddress.ToString());
        return ValueTask.CompletedTask;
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
