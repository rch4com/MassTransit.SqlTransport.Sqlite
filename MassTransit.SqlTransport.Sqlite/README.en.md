# MassTransit.SqlTransport.Sqlite

SQLite implementation of MassTransit SQL Transport. Ported from the SQL Server version to enable MassTransit SQL Transport functionality with SQLite databases.

## Overview

This library enables the use of SQLite as a transport layer for MassTransit message bus. It allows you to leverage MassTransit's SQL Transport features without SQL Server, making it ideal for local development environments or lightweight applications.

## Key Features

- ✅ **Publish/Subscribe** messaging
- ✅ **Send/Receive** messaging
- ✅ **Message Scheduling** (Delayed Messages)
- ✅ **Dead Letter Queue** support
- ✅ **Error Queue** support
- ✅ **WAL Mode** (Write-Ahead Logging)
- ✅ **Message retry and locking**

## Installation

```bash
dotnet add package MassTransit.SqlTransport.Sqlite
```

## Usage

### Basic Configuration

```csharp
using MassTransit;
using MassTransit.SqlTransport.Sqlite;

services.AddMassTransit(x =>
{
    x.AddConsumer<MyMessageConsumer>();
    
    x.UsingSqlite((context, cfg) =>
    {
        cfg.ConfigureEndpoints(context);
    });
});

// Register database migration service
services.AddSqliteMigrationHostedService(create: true);
```

### Connection String Configuration

```csharp
services.AddMassTransit(x =>
{
    x.UsingSqlite((context, cfg) =>
    {
        cfg.ConnectionString = "Data Source=masstransit.db;Cache=Shared";
        cfg.ConfigureEndpoints(context);
    });
});
```

### Using appsettings.json

```json
{
  "ConnectionStrings": {
    "MassTransitSqlite": "Data Source=masstransit.db;Cache=Shared"
  }
}
```

```csharp
services.Configure<SqlTransportOptions>(options =>
{
    options.ConnectionString = configuration.GetConnectionString("MassTransitSqlite");
});
```

### Publishing Messages

```csharp
public class MyService
{
    private readonly IBus _bus;
    
    public MyService(IBus bus)
    {
        _bus = bus;
    }
    
    public async Task SendMessage()
    {
        await _bus.Publish(new MyMessage { Id = Guid.NewGuid(), Text = "Hello!" });
    }
}
```

### Consuming Messages

```csharp
public class MyMessageConsumer : IConsumer<MyMessage>
{
    public Task Consume(ConsumeContext<MyMessage> context)
    {
        Console.WriteLine($"Received: {context.Message.Text}");
        return Task.CompletedTask;
    }
}
```

## Database Schema

### Table Structure

| Table | Description |
|-------|-------------|
| `transport_queue` | Queue information (Normal, Error, DeadLetter types) |
| `transport_topic` | Topic information |
| `transport_message` | Message body storage |
| `transport_message_delivery` | Message delivery state management |
| `transport_topic_subscription` | Topic-to-topic subscriptions |
| `transport_queue_subscription` | Topic-to-queue subscriptions |
| `transport_scheduled_message` | Scheduled messages |
| `transport_queue_metric` | Queue metrics |
| `transport_queue_metric_capture` | Metric captures |

### Queue Types

| Type | Value | Description |
|------|-------|-------------|
| Normal | 1 | Regular message queue |
| Error | 2 | Error message queue |
| DeadLetter | 3 | Dead letter queue (max retries exceeded) |

## ⚠️ Important Notes

### 1. Database File Management
- SQLite is a file-based database
- Use `Cache=Shared` option for multi-connection support
- Establish proper backup strategies for production environments

### 2. WAL Mode
- The library automatically enables WAL mode
- WAL files (`*.db-wal`, `*.db-shm`) will be created
- These files must be moved together when relocating the database

### 3. Schema Change Compatibility
- Not compatible with previous schema versions
- Delete existing `.db` files and recreate when upgrading
- Backup important data before upgrading

### 4. Concurrency Limitations
- SQLite is single-file based and not suitable for high concurrency
- Use SQL Server Transport for high-performance requirements

### 5. Differences from SQL Server
- Uses inline SQL instead of Stored Procedures
- GUIDs stored as TEXT (not BLOB)
- DateTimes stored as TEXT

## Changelog

### v1.0.0 (2026-01-20)
- **Initial Release**
- SQLite implementation based on SQL Server Transport
- Message/MessageDelivery table separation (identical to SQL Server structure)
- Added Dapper TypeHandlers (Guid, DateTimeOffset, Uri)
- Queue Type support (Normal, Error, DeadLetter)
- Added QueueMetric tables
- Automatic WAL mode activation

### Development History
1. **SQLite SQL syntax fixes** - `DELETE...LIMIT` → rowid subquery
2. **Dapper multi-query issue resolution** - Separate UPDATE/SELECT execution
3. **Enhanced exception handling** - Added try-catch to SqliteDbConnectionContext
4. **Message/MessageDelivery separation** - Changed to match SQL Server structure
5. **Added TypeHandlers** - Guid, DateTimeOffset, Uri support

## License

Apache License 2.0

## Related Links

- [MassTransit Documentation](https://masstransit.io)
- [MassTransit SQL Transport](https://masstransit.io/documentation/transports/sql)
- [MassTransit GitHub](https://github.com/MassTransit/MassTransit)
