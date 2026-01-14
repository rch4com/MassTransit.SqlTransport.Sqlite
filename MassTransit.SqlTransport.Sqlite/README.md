# MassTransit.SqlTransport.Sqlite

MassTransit을 위한 SQLite 기반 메시지 저장소 구현체로, Dapper와 Microsoft.Data.Sqlite를 사용하여 메시지 영속성을 제공합니다.

## 기능

- **SQLite 영속성**: 로컬 SQLite 데이터베이스 파일에 메시지를 저장합니다.
- **경량화**: 고성능 데이터 액세스를 위해 Dapper를 사용합니다.
- **메시지 상태 관리**: 메시지 상태(`Pending`, `Processing`, `Processed`, `Failed`)를 추적합니다.
- **확장성**: `IServiceCollection` 및 MassTransit과 쉽게 통합할 수 있는 확장 메서드를 제공합니다.

## 설치

솔루션에 `MassTransit.SqlTransport.Sqlite` 프로젝트 참조를 추가하세요.

종속성:
- `MassTransit`
- `Microsoft.Data.Sqlite`
- `Dapper`
- `Microsoft.Extensions.DependencyInjection`

## 사용법

### 1. 등록 (Registration)

`UsingSqliteTransport` 확장 메서드를 사용하여 의존성 주입 컨테이너에 SQLite 전송을 등록할 수 있습니다:

```csharp
using MassTransit.SqlTransport.Sqlite;

var builder = Host.CreateApplicationBuilder(args);

// SQLite 저장소 지원과 함께 MassTransit 등록
builder.Services.UsingSqliteTransport("Data Source=messages.db", options =>
{
    options.PollingInterval = TimeSpan.FromMilliseconds(100);
});

// 또는 MassTransit 버스를 수동으로 구성해야 하는 경우:
builder.Services.UsingSqliteTransport("Data Source=messages.db", busConfig =>
{
    busConfig.AddConsumer<MyConsumer>();
    busConfig.UsingInMemory((ctx, cfg) => cfg.ConfigureEndpoints(ctx));
});
```

### 2. 메시지 저장 (Storing Messages)

`ISqliteMessageStore`를 주입받아 수동으로 메시지를 저장할 수 있습니다 (예: Outbox 패턴 또는 감사 로그):

```csharp
public class MessageSender
{
    private readonly ISqliteMessageStore _store;

    public MessageSender(ISqliteMessageStore store)
    {
        _store = store;
    }

    public async Task SaveMessage(MyMessage message)
    {
        await _store.StoreMessageAsync(new StoredMessage
        {
            QueueName = "my-queue",
            MessageType = nameof(MyMessage),
            Body = JsonSerializer.Serialize(message)
        });
    }
}
```

### 3. 메시지 조회 (Retrieving Messages)

처리를 위해 대기 중인(Pending) 메시지를 조회할 수 있습니다:

```csharp
var messages = await _store.GetPendingMessagesAsync("my-queue");

foreach (var msg in messages)
{
    // 메시지 처리 로직...
    await _store.MarkAsProcessedAsync(msg.Id);
}
```

## 스키마 (Schema)

이 라이브러리는 다음과 같은 구조의 `Messages` 테이블을 자동으로 생성합니다:

- `Id` (기본 키)
- `QueueName`
- `MessageType`
- `Body` (메시지 본문)
- `Headers`
- `Status` (Pending, Processed 등)
- `CreatedAt`, `ScheduledAt`, `ProcessedAt`
- `Error`
