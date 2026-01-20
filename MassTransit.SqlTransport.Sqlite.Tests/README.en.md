# MassTransit.SqlTransport.Sqlite.Tests

Test project for the MassTransit.SqlTransport.Sqlite library.

## Overview

This project contains unit tests and integration tests to verify the functionality of the SQLite Transport library.

## Test Structure

### Test Classes

| Class | Description | Test Count |
|-------|-------------|------------|
| `SqliteIntegrationTests` | MassTransit integration tests | 1 |
| `SqliteMessageStoreTests` | Message store unit tests | 4 |

### Test List

#### SqliteIntegrationTests
- `Should_Support_Publish_and_Consume` - Message publish and consume integration test

#### SqliteMessageStoreTests
- `StoreMessage_ShouldPersistMessage` - Message storage test
- `GetPendingMessages_ShouldReturnPendingOnly` - Pending message retrieval test
- `MarkAsProcessed_ShouldUpdateStatus` - Processed status update test
- `MarkAsFailed_ShouldUpdateStatusAndError` - Failed status update test

## Usage

### Run All Tests

```bash
cd MassTransit.SqlTransport.Sqlite.Tests
dotnet test
```

### Run Tests for Specific Framework

```bash
dotnet test -f net8.0
dotnet test -f net9.0
dotnet test -f net10.0
```

### Run Specific Tests

```bash
# Run integration tests only
dotnet test --filter "FullyQualifiedName~SqliteIntegrationTests"

# Run message store tests only
dotnet test --filter "FullyQualifiedName~SqliteMessageStoreTests"

# Run a single specific test
dotnet test --filter "FullyQualifiedName=MassTransit.SqlTransport.Sqlite.Tests.SqliteIntegrationTests.Should_Support_Publish_and_Consume"
```

### Verbose Logging

```bash
dotnet test --logger "console;verbosity=detailed"
```

### Generate TRX Result File

```bash
dotnet test --logger "trx;logfilename=results.trx"
```

## Test Environment

### Supported Frameworks
- .NET 8.0
- .NET 9.0
- .NET 10.0

### Dependencies
- xUnit 2.9+
- xUnit.runner.visualstudio
- Microsoft.NET.Test.Sdk

## ⚠️ Important Notes

### 1. Test Isolation
- Tests use `[Collection("SqliteIntegration")]` for sequential execution
- Prevents test interference from xUnit's parallel execution

### 2. Database Files
- Integration tests use `masstransit_test.db` file
- It's recommended to delete existing DB files before testing
  ```bash
  Remove-Item *.db* -ErrorAction SilentlyContinue
  ```

### 3. Message Store Tests
- `SqliteMessageStoreTests` uses in-memory database
- Runs independently from file-based DB

### 4. TaskCompletionSource Reuse
- `PingConsumer` uses a static `TaskCompletionSource`
- `PingConsumer.Reset()` is called before each test
- Follow this pattern when adding new tests

### 5. Timeout Settings
- Integration tests have a 10-second timeout
- May need to increase timeout on slower environments

## Guide for Adding Tests

### Adding New Integration Tests

```csharp
[Collection("SqliteIntegration")]
public class MyNewTests
{
    [Fact]
    public async Task My_New_Test()
    {
        // Test code
    }
}
```

### Adding New Consumers

```csharp
public class MyConsumer : IConsumer<MyMessage>
{
    static TaskCompletionSource<MyMessage> _completed = new();
    
    public static TaskCompletionSource<MyMessage> Completed => _completed;
    
    public static void Reset() => _completed = new TaskCompletionSource<MyMessage>();

    public Task Consume(ConsumeContext<MyMessage> context)
    {
        _completed.TrySetResult(context.Message);
        return Task.CompletedTask;
    }
}
```

## Changelog

### 2026-01-20
- **Added integration tests** - `Should_Support_Publish_and_Consume`
- **Fixed test isolation** - Added `[Collection]` attribute
- **Introduced PingConsumer Reset pattern**
- **Added debug logging** - Message ID output

### Test Bug Fixes
1. **Static TaskCompletionSource issue** - Added Reset() method
2. **xUnit parallel execution issue** - Sequential execution via Collection
3. **Fixed DB inspection code** - Reflected Message/MessageDelivery schema separation

## License

Apache License 2.0
