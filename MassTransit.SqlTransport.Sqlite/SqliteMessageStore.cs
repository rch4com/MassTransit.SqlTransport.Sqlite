using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using System.Data;
using Dapper;
using Microsoft.Data.Sqlite;
using MassTransit;

namespace MassTransit.SqlTransport.Sqlite
{
    public class SqliteMessageStore : IDisposable
    {
        private readonly SqlTransportOptions _options;
        private readonly SqliteConnection _connection;

        static SqliteMessageStore()
        {
            SqlMapper.AddTypeHandler(new SqliteGuidTypeHandler());
        }

        public SqliteMessageStore(SqlTransportOptions options)
        {
            _options = options;
            _connection = new SqliteConnection(_options.ConnectionString);
        }

        private class SqliteGuidTypeHandler : SqlMapper.TypeHandler<Guid>
        {
            public override void SetValue(IDbDataParameter parameter, Guid value)
            {
                parameter.Value = value.ToString();
            }

            public override Guid Parse(object value)
            {
                return value switch
                {
                    string s => Guid.Parse(s),
                    byte[] b => new Guid(b),
                    _ => Guid.Parse(value.ToString()!)
                };
            }
        }

        public async Task InitializeAsync()
        {
            await _connection.OpenAsync();

            var sql = @"
                CREATE TABLE IF NOT EXISTS messages (
                    Id BLOB PRIMARY KEY,
                    QueueName TEXT NOT NULL,
                    MessageType TEXT NOT NULL,
                    Body TEXT NOT NULL,
                    CreatedAt DATETIME NOT NULL,
                    Status INTEGER NOT NULL,
                    ProcessedAt DATETIME,
                    Error TEXT,
                    DeliveryAttempts INTEGER NOT NULL DEFAULT 0
                );";

            await _connection.ExecuteAsync(sql);
        }

        public Task<Guid> StoreMessageAsync(StoredMessage message)
        {
            if (message.Id == Guid.Empty)
                message.Id = Guid.NewGuid();

            var sql = @"
                INSERT INTO messages (Id, QueueName, MessageType, Body, CreatedAt, Status, ProcessedAt, Error, DeliveryAttempts)
                VALUES (@Id, @QueueName, @MessageType, @Body, @CreatedAt, @Status, @ProcessedAt, @Error, @DeliveryAttempts);";

            return _connection.ExecuteAsync(sql, message).ContinueWith(_ => message.Id);
        }

        public async Task<StoredMessage?> GetMessageAsync(Guid id)
        {
            var sql = "SELECT * FROM messages WHERE Id = @Id";
            return await _connection.QueryFirstOrDefaultAsync<StoredMessage>(sql, new { Id = id });
        }

        public async Task<IEnumerable<StoredMessage>> GetPendingMessagesAsync(string queueName)
        {
            var sql = "SELECT * FROM messages WHERE QueueName = @QueueName AND Status = @Status";
            return await _connection.QueryAsync<StoredMessage>(sql, new { QueueName = queueName, Status = (int)MessageStatus.Pending });
        }

        public async Task MarkAsProcessedAsync(Guid id)
        {
            var sql = @"
                UPDATE messages 
                SET Status = @Status, ProcessedAt = @ProcessedAt 
                WHERE Id = @Id";
            
            await _connection.ExecuteAsync(sql, new 
            { 
                Id = id, 
                Status = MessageStatus.Processed, 
                ProcessedAt = DateTime.UtcNow 
            });
        }

        public async Task MarkAsFailedAsync(Guid id, string error)
        {
            var sql = @"
                UPDATE messages 
                SET Status = @Status, Error = @Error, DeliveryAttempts = DeliveryAttempts + 1
                WHERE Id = @Id";

            await _connection.ExecuteAsync(sql, new 
            { 
                Id = id, 
                Status = MessageStatus.Failed, 
                Error = error 
            });
        }

        public void Dispose()
        {
            _connection?.Dispose();
            GC.SuppressFinalize(this);
        }
    }
}
