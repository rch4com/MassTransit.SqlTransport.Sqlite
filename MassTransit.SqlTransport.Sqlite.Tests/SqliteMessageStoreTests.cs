using System;
using System.Threading.Tasks;
using MassTransit.SqlTransport.Sqlite;
using Xunit;

namespace MassTransit.SqlTransport.Sqlite.Tests
{
    public class SqliteMessageStoreTests : IAsyncLifetime
    {
        private SqliteMessageStore _store = null!;
        private const string ConnectionString = "Data Source=:memory:";

        public async Task InitializeAsync()
        {
            var options = new SqliteTransportOptions { ConnectionString = ConnectionString };
            _store = new SqliteMessageStore(options);
            await _store.InitializeAsync();
        }

        public Task DisposeAsync()
        {
            _store?.Dispose();
            return Task.CompletedTask;
        }

        [Fact]
        public async Task StoreMessage_ShouldPersistMessage()
        {
            // Arrange
            var message = new StoredMessage
            {
                Id = Guid.NewGuid(),
                QueueName = "test-queue",
                MessageType = "TestMessage",
                Body = "{ \"data\": \"test\" }",
                CreatedAt = DateTime.UtcNow
            };

            // Act
            var id = await _store.StoreMessageAsync(message);

            // Assert
            Assert.Equal(message.Id, id);
            var retrieved = await _store.GetMessageAsync(id);
            Assert.NotNull(retrieved);
            Assert.Equal(message.QueueName, retrieved.QueueName);
            Assert.Equal(message.Body, retrieved.Body);
        }

        [Fact]
        public async Task GetPendingMessages_ShouldReturnPendingOnly()
        {
            // Arrange
            var pending = new StoredMessage
            {
                QueueName = "test-queue",
                MessageType = "TestMessage",
                Body = "{ \"status\": \"pending\" }",
                Status = MessageStatus.Pending
            };
            var processed = new StoredMessage
            {
                QueueName = "test-queue",
                MessageType = "TestMessage",
                Body = "{ \"status\": \"processed\" }",
                Status = MessageStatus.Processed
            };

            await _store.StoreMessageAsync(pending);
            // Manually store a processed message via workaround
            var procId = await _store.StoreMessageAsync(processed);
            await _store.MarkAsProcessedAsync(procId);

            // Act
            var messages = await _store.GetPendingMessagesAsync("test-queue");

            // Assert
            Assert.Single(messages);
        }

        [Fact]
        public async Task MarkAsProcessed_ShouldUpdateStatus()
        {
            // Arrange
            var message = new StoredMessage
            {
                QueueName = "test-queue",
                MessageType = "TestMessage",
                Body = "test"
            };
            var id = await _store.StoreMessageAsync(message);

            // Act
            await _store.MarkAsProcessedAsync(id);
            var retrieved = await _store.GetMessageAsync(id);

            // Assert
            Assert.NotNull(retrieved);
            Assert.Equal(MessageStatus.Processed, retrieved.Status);
            Assert.NotNull(retrieved.ProcessedAt);
        }

        [Fact]
        public async Task MarkAsFailed_ShouldUpdateStatusAndError()
        {
            // Arrange
            var message = new StoredMessage
            {
                QueueName = "test-queue",
                MessageType = "TestMessage",
                Body = "test"
            };
            var id = await _store.StoreMessageAsync(message);
            var errorMessage = "Test error";

            // Act
            await _store.MarkAsFailedAsync(id, errorMessage);
            var retrieved = await _store.GetMessageAsync(id);

            // Assert
            Assert.NotNull(retrieved);
            Assert.Equal(MessageStatus.Failed, retrieved.Status);
            Assert.Equal(errorMessage, retrieved.Error);
            Assert.Equal(1, retrieved.DeliveryAttempts);
        }
    }
}
