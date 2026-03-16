# MassTransit.SqlTransport.Sqlite

A SQLite-based MassTransit message transport implementation. Following the same patterns as MassTransit's SQL Server transport, it provides message persistence using a lightweight embedded database.

## ✨ Key Features

- 🗄️ **SQLite-based Message Store** - Optimized concurrency with Write-Ahead Logging (WAL) mode
- 🔄 **Full MassTransit Integration** - Support for all messaging patterns: Send, Publish, Receive
- 📊 **Topic & Queue Management** - Complete support for topics, queues, and subscriptions
- ⏱️ **Scheduling Support** - Delayed send and scheduled messages
- 🔒 **Transaction Support** - ACID guarantees and retry policies
- 🚀 **Auto Migration** - Automatic database schema creation
- 📦 **Multi-Targeting** - Supports .NET 8.0, 9.0, 10.0

## 📥 Installation

```bash
dotnet add package MassTransit.SqlTransport.Sqlite
```

## 🚀 Quick Start

### 1. Basic Setup

```csharp
using MassTransit;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

var host = Host.CreateDefaultBuilder(args)
    .ConfigureServices((context, services) =>
    {
        services.AddMassTransit(x =>
        {
            x.AddConsumer<OrderConsumer>();
            
            // Use SQLite transport
            x.UsingSqlite("Data Source=masstransit.db", (context, cfg) =>
            {
                cfg.ConfigureEndpoints(context);
            });
        });
        
        // Auto-create database
        services.AddSqliteMigrationHostedService(create: true, delete: false);
    })
    .Build();

await host.RunAsync();
```

### 2. Define Messages

```csharp
public record OrderSubmitted(Guid OrderId, string CustomerName, decimal Total);
```

### 3. Create Consumer

```csharp
public class OrderConsumer : IConsumer<OrderSubmitted>
{
    public async Task Consume(ConsumeContext<OrderSubmitted> context)
    {
        var order = context.Message;
        Console.WriteLine($"Processing order {order.OrderId} for {order.CustomerName}");
        
        // Business logic
        await Task.Delay(100);
        
        // Publish another message
        await context.Publish(new OrderProcessed(order.OrderId));
    }
}
```

### 4. Publish Messages

```csharp
public class OrderService
{
    private readonly IBus _bus;
    
    public OrderService(IBus bus)
    {
        _bus = bus;
    }
    
    public async Task SubmitOrder(OrderSubmitted order)
    {
        // Publish message - automatically saved to SQLite
        await _bus.Publish(order);
    }
}
```

## 🔧 Advanced Configuration

### Connection String Options

```csharp
x.UsingSqlite("Data Source=messages.db;Cache=Shared;Mode=ReadWriteCreate", (context, cfg) =>
{
    // Additional configuration
    cfg.PrefetchCount = 100;
    cfg.ConcurrentMessageLimit = 10;
    
    cfg.ConfigureEndpoints(context);
});
```

### Migration Options

```csharp
services.AddSqliteMigrationHostedService(options =>
{
    options.CreateDatabase = true;      // Create database
    options.CreateSchema = true;        // Create schema
    options.CreateInfrastructure = true; // Create tables/indexes
    options.DeleteDatabase = false;     // Delete existing DB (caution!)
});
```

## 📁 Database Schema

The SQLite transport automatically creates the following tables:

- **`transport_queue`** - Queue definitions
- **`transport_topic`** - Topic definitions
- **`transport_topic_subscription`** - Topic-to-topic subscriptions
- **`transport_queue_subscription`** - Topic-to-queue subscriptions
- **`transport_message`** - Message store
- **`transport_scheduled_message`** - Scheduled messages

## 🎯 Use Cases

### 1. Development & Testing
- Local development without external message brokers
- Integration testing with message flow verification
- Isolated test environments in CI/CD pipelines

### 2. Lightweight Applications
- Single-instance applications
- Embedded systems
- Simple background job processing

### 3. Offline-First Applications
- Desktop apps that work without network
- Local message queuing until synchronization

## 📊 Performance Characteristics

- **WAL Mode**: Improved concurrency (concurrent reads and writes)
- **Shared Cache**: Better performance with multiple connections
- **Intelligent Retry Policy**: Automatically handles `database is locked` (SQLITE_BUSY) errors with an incremental backoff strategy (`50ms`, `100ms`, `200ms`, `500ms`, `1000ms`). This significantly improves stability in multi-instance scenarios.
- **Enterprise Logging**: Integrated with MassTransit's `LogContext`, allowing seamless log collection through standard providers (Serilog, NLog, etc.), replacing internal console outputs.
- **Indexing**: Optimized with priority and partition key indexes

## 📝 Examples

See the [Sample Project](./MassTransit.SqlTransport.Sqlite.Sample) for complete examples:

```bash
cd MassTransit.SqlTransport.Sqlite.Sample
dotnet run
```

## 🔄 Comparison with SQL Server Transport

| Feature | SQLite | SQL Server |
|---------|--------|------------|
| Installation | ⭐ None (embedded) | Separate server required |
| Performance | ⭐ Local I/O | Network overhead |
| Scalability | Single process | ⭐ Multi-instance |
| Concurrency | Limited (WAL mode) | ⭐ High |
| Operations | ⭐ Simple | Management required |
| Use Cases | Dev/Test/Lightweight | Production/HA |

## 🏗️ Architecture

```
MassTransit.SqlTransport.Sqlite
├── Configuration/               # Extension methods and configuration
│   ├── ISqliteSqlHostConfigurator.cs
│   ├── SqliteBusFactoryConfiguratorExtensions.cs
│   ├── SqliteDbTransportConfigurationExtensions.cs
│   └── SqliteHostConfigurationExtensions.cs
└── SqlTransport/Sqlite/        # Core implementation
    ├── ISqliteSqlTransportConnection.cs
    ├── SqliteSqlTransportConnection.cs
    ├── SqliteSqlHostConfigurator.cs
    ├── SqliteSqlHostSettings.cs
    ├── SqliteConnectionContextFactory.cs
    ├── SqliteDbConnectionContext.cs
    ├── SqliteClientContext.cs
    ├── SqliteDatabaseMigrator.cs
    └── SqliteSqlTransportOptionsExtensions.cs
```

## 🤝 Contributing

Contributions are welcome! Please open an issue or submit a Pull Request.

## 📄 License

This project is licensed under the [Apache License 2.0](LICENSE).

## 🔗 Related Links

- [MassTransit Official Documentation](https://masstransit.io/)
- [MassTransit SQL Transport](https://masstransit.io/documentation/transports/sql)
- [SQLite Official Website](https://www.sqlite.org/)

## 💡 Tips

### Verify WAL Mode
```sql
PRAGMA journal_mode;  -- Result: wal
```

### Monitor Messages
```sql
SELECT queue_id, COUNT(*) as message_count, 
       MIN(enqueue_time) as oldest_message
FROM transport_message
WHERE consumer_id IS NULL
GROUP BY queue_id;
```

### Database Optimization
```sql
PRAGMA optimize;
VACUUM;
```

## ⚠️ Considerations

1. **Production Use**: Recommended for single-instance applications only
2. **Concurrency**: Limited multi-process access even with WAL mode
3. **File System**: Be cautious using SQLite on network drives
4. **Backup**: Regularly backup database files

## 📞 Support

If you encounter issues or have questions, please submit them to [GitHub Issues](https://github.com/rch4com/MassTransit.SqlTransport.Sqlite/issues).

---

[한국어 버전 (Korean Version)](./README.md)
