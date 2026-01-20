using System;

namespace MassTransit.SqlTransport.Sqlite
{
    public class StoredMessage
    {
        public Guid Id { get; set; }
        public string QueueName { get; set; } = null!;
        public string MessageType { get; set; } = null!;
        public string Body { get; set; } = null!;
        public DateTime CreatedAt { get; set; }
        public MessageStatus Status { get; set; }
        public DateTime? ProcessedAt { get; set; }
        public string? Error { get; set; }
        public int DeliveryAttempts { get; set; }
    }
}
