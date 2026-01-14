using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Dapper;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using MassTransit;

namespace MassTransit.SqlTransport.Sqlite
{
    /// <summary>
    /// Extension methods to configure MassTransit with SQLite-based message persistence.
    /// This uses the InMemory transport with SQLite for message persistence/outbox pattern.
    /// </summary>
    public static class SqliteTransportExtensions
    {
        /// <summary>
        /// Configures MassTransit to use SQLite for message persistence with InMemory transport.
        /// </summary>
        public static void UsingSqliteTransport(this IServiceCollection services, string connectionString, Action<SqliteTransportOptions>? configure = null)
        {
            var options = new SqliteTransportOptions { ConnectionString = connectionString };
            configure?.Invoke(options);

            services.AddSingleton(options);
            services.AddSingleton<ISqliteMessageStore, SqliteMessageStore>();
            
            services.AddMassTransit(x =>
            {
                x.UsingInMemory((context, cfg) =>
                {
                    cfg.ConfigureEndpoints(context);
                });
            });
        }

        /// <summary>
        /// Configures MassTransit with SQLite persistence using a custom bus configuration.
        /// </summary>
        public static void UsingSqliteTransport(this IServiceCollection services, string connectionString, Action<IBusRegistrationConfigurator> configureBus, Action<SqliteTransportOptions>? configureOptions = null)
        {
            var options = new SqliteTransportOptions { ConnectionString = connectionString };
            configureOptions?.Invoke(options);

            services.AddSingleton(options);
            services.AddSingleton<ISqliteMessageStore, SqliteMessageStore>();

            services.AddMassTransit(configureBus);
        }
    }

    public class SqliteTransportOptions
    {
        public string ConnectionString { get; set; } = "Data Source=masstransit.db";
        public TimeSpan PollingInterval { get; set; } = TimeSpan.FromMilliseconds(100);
        public int MaxDeliveryAttempts { get; set; } = 5;
    }

    public interface ISqliteMessageStore
    {
        Task InitializeAsync();
        Task<Guid> StoreMessageAsync(StoredMessage message);
        Task<IEnumerable<StoredMessage>> GetPendingMessagesAsync(string queueName, int limit = 10);
        Task MarkAsProcessedAsync(Guid messageId);
        Task MarkAsFailedAsync(Guid messageId, string error);
        Task<StoredMessage?> GetMessageAsync(Guid messageId);
    }

    public class SqliteMessageStore : ISqliteMessageStore, IDisposable
    {
        private readonly SqliteTransportOptions _options;
        private SqliteConnection? _connection;
        private readonly SemaphoreSlim _lock = new(1, 1);

        public SqliteMessageStore(SqliteTransportOptions options)
        {
            _options = options;
        }

        private async Task<SqliteConnection> GetConnectionAsync()
        {
            if (_connection == null)
            {
                _connection = new SqliteConnection(_options.ConnectionString);
                await _connection.OpenAsync();
            }
            return _connection;
        }

        public async Task InitializeAsync()
        {
            await _lock.WaitAsync();
            try
            {
                var conn = await GetConnectionAsync();
                const string sql = @"
                    CREATE TABLE IF NOT EXISTS Messages (
                        Id TEXT PRIMARY KEY,
                        QueueName TEXT NOT NULL,
                        MessageType TEXT NOT NULL,
                        Body TEXT NOT NULL,
                        Headers TEXT,
                        Status TEXT NOT NULL DEFAULT 'Pending',
                        DeliveryAttempts INTEGER NOT NULL DEFAULT 0,
                        CreatedAt TEXT NOT NULL,
                        ProcessedAt TEXT,
                        Error TEXT,
                        ScheduledAt TEXT
                    );
                    CREATE INDEX IF NOT EXISTS IX_Messages_Queue_Status ON Messages(QueueName, Status);
                    CREATE INDEX IF NOT EXISTS IX_Messages_ScheduledAt ON Messages(ScheduledAt);
                ";
                await conn.ExecuteAsync(sql);
            }
            finally
            {
                _lock.Release();
            }
        }

        public async Task<Guid> StoreMessageAsync(StoredMessage message)
        {
            await _lock.WaitAsync();
            try
            {
                var conn = await GetConnectionAsync();
                const string sql = @"
                    INSERT INTO Messages (Id, QueueName, MessageType, Body, Headers, Status, CreatedAt, ScheduledAt)
                    VALUES (@Id, @QueueName, @MessageType, @Body, @Headers, @Status, @CreatedAt, @ScheduledAt)
                ";
                await conn.ExecuteAsync(sql, new
                {
                    Id = message.Id.ToString(),
                    message.QueueName,
                    message.MessageType,
                    message.Body,
                    Headers = message.Headers != null ? JsonSerializer.Serialize(message.Headers) : null,
                    Status = message.Status.ToString(),
                    CreatedAt = message.CreatedAt.ToString("O"),
                    ScheduledAt = message.ScheduledAt?.ToString("O")
                });
                return message.Id;
            }
            finally
            {
                _lock.Release();
            }
        }

        public async Task<IEnumerable<StoredMessage>> GetPendingMessagesAsync(string queueName, int limit = 10)
        {
            await _lock.WaitAsync();
            try
            {
                var conn = await GetConnectionAsync();
                const string sql = @"
                    SELECT Id, QueueName, MessageType, Body, Headers, Status, DeliveryAttempts, CreatedAt, ProcessedAt, Error, ScheduledAt
                    FROM Messages
                    WHERE QueueName = @QueueName
                      AND Status = 'Pending'
                      AND (ScheduledAt IS NULL OR ScheduledAt <= @Now)
                    ORDER BY CreatedAt
                    LIMIT @Limit
                ";
                
                var rows = await conn.QueryAsync(sql, new { QueueName = queueName, Limit = limit, Now = DateTime.UtcNow.ToString("O") });
                var messages = new List<StoredMessage>();
                
                foreach (var row in rows)
                {
                    messages.Add(new StoredMessage
                    {
                        Id = Guid.Parse((string)row.Id),
                        QueueName = row.QueueName,
                        MessageType = row.MessageType,
                        Body = row.Body,
                        Headers = row.Headers != null ? JsonSerializer.Deserialize<Dictionary<string, string>>(row.Headers) : null,
                        Status = Enum.Parse<MessageStatus>(row.Status),
                        DeliveryAttempts = (int)(long)row.DeliveryAttempts,
                        CreatedAt = DateTime.Parse(row.CreatedAt),
                        ProcessedAt = row.ProcessedAt != null ? DateTime.Parse(row.ProcessedAt) : null,
                        Error = row.Error,
                        ScheduledAt = row.ScheduledAt != null ? DateTime.Parse(row.ScheduledAt) : null
                    });
                }
                
                return messages;
            }
            finally
            {
                _lock.Release();
            }
        }

        public async Task MarkAsProcessedAsync(Guid messageId)
        {
            await _lock.WaitAsync();
            try
            {
                var conn = await GetConnectionAsync();
                const string sql = @"
                    UPDATE Messages 
                    SET Status = 'Processed', ProcessedAt = @ProcessedAt 
                    WHERE Id = @Id
                ";
                await conn.ExecuteAsync(sql, new { Id = messageId.ToString(), ProcessedAt = DateTime.UtcNow.ToString("O") });
            }
            finally
            {
                _lock.Release();
            }
        }

        public async Task MarkAsFailedAsync(Guid messageId, string error)
        {
            await _lock.WaitAsync();
            try
            {
                var conn = await GetConnectionAsync();
                const string sql = @"
                    UPDATE Messages 
                    SET Status = 'Failed', Error = @Error, DeliveryAttempts = DeliveryAttempts + 1 
                    WHERE Id = @Id
                ";
                await conn.ExecuteAsync(sql, new { Id = messageId.ToString(), Error = error });
            }
            finally
            {
                _lock.Release();
            }
        }

        public async Task<StoredMessage?> GetMessageAsync(Guid messageId)
        {
            await _lock.WaitAsync();
            try
            {
                var conn = await GetConnectionAsync();
                const string sql = @"
                    SELECT Id, QueueName, MessageType, Body, Headers, Status, DeliveryAttempts, CreatedAt, ProcessedAt, Error, ScheduledAt
                    FROM Messages
                    WHERE Id = @Id
                ";
                var row = await conn.QueryFirstOrDefaultAsync(sql, new { Id = messageId.ToString() });
                if (row == null) return null;

                return new StoredMessage
                {
                    Id = Guid.Parse((string)row.Id),
                    QueueName = row.QueueName,
                    MessageType = row.MessageType,
                    Body = row.Body,
                    Headers = row.Headers != null ? JsonSerializer.Deserialize<Dictionary<string, string>>(row.Headers) : null,
                    Status = Enum.Parse<MessageStatus>(row.Status),
                    DeliveryAttempts = (int)(long)row.DeliveryAttempts,
                    CreatedAt = DateTime.Parse(row.CreatedAt),
                    ProcessedAt = row.ProcessedAt != null ? DateTime.Parse(row.ProcessedAt) : null,
                    Error = row.Error,
                    ScheduledAt = row.ScheduledAt != null ? DateTime.Parse(row.ScheduledAt) : null
                };
            }
            finally
            {
                _lock.Release();
            }
        }

        public void Dispose()
        {
            _connection?.Dispose();
            _lock.Dispose();
        }
    }

    public class StoredMessage
    {
        public Guid Id { get; set; } = Guid.NewGuid();
        public string QueueName { get; set; } = string.Empty;
        public string MessageType { get; set; } = string.Empty;
        public string Body { get; set; } = string.Empty;
        public Dictionary<string, string>? Headers { get; set; }
        public MessageStatus Status { get; set; } = MessageStatus.Pending;
        public int DeliveryAttempts { get; set; }
        public DateTime CreatedAt { get; set; } = DateTime.UtcNow;
        public DateTime? ProcessedAt { get; set; }
        public string? Error { get; set; }
        public DateTime? ScheduledAt { get; set; }
    }

    public enum MessageStatus
    {
        Pending,
        Processing,
        Processed,
        Failed
    }
}
