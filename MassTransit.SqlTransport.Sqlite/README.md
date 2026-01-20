# MassTransit.SqlTransport.Sqlite

MassTransit SQL Transport의 SQLite 구현체입니다. SQL Server 버전의 기능을 SQLite 데이터베이스에서 사용할 수 있도록 포팅되었습니다.

## 개요

이 라이브러리는 MassTransit 메시지 버스에서 SQLite를 전송 계층(Transport)으로 사용할 수 있게 해줍니다. 로컬 개발 환경이나 경량 애플리케이션에서 SQL Server 없이도 MassTransit의 SQL Transport 기능을 활용할 수 있습니다.

## 주요 기능

- ✅ **메시지 발행/구독** (Publish/Subscribe)
- ✅ **메시지 전송/수신** (Send/Receive)
- ✅ **메시지 스케줄링** (Delayed Messages)
- ✅ **Dead Letter Queue 지원**
- ✅ **Error Queue 지원**
- ✅ **WAL 모드** (Write-Ahead Logging)
- ✅ **메시지 재시도 및 잠금**

## 설치

```bash
dotnet add package MassTransit.SqlTransport.Sqlite
```

## 사용법

### 기본 설정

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

// 데이터베이스 마이그레이션 서비스 등록
services.AddSqliteMigrationHostedService(create: true);
```

### 연결 문자열 설정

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

### appsettings.json 사용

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

### 메시지 발행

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

### 메시지 소비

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

## 데이터베이스 스키마

### 테이블 구조

| 테이블 | 설명 |
|--------|------|
| `transport_queue` | 큐 정보 (Normal, Error, DeadLetter 타입) |
| `transport_topic` | 토픽 정보 |
| `transport_message` | 메시지 본문 저장 |
| `transport_message_delivery` | 메시지 배달 상태 관리 |
| `transport_topic_subscription` | 토픽 간 구독 |
| `transport_queue_subscription` | 토픽-큐 구독 |
| `transport_scheduled_message` | 예약 메시지 |
| `transport_queue_metric` | 큐 메트릭 |
| `transport_queue_metric_capture` | 메트릭 캡처 |

### Queue Type

| 타입 | 값 | 설명 |
|------|-----|------|
| Normal | 1 | 일반 메시지 큐 |
| Error | 2 | 에러 발생 메시지 큐 |
| DeadLetter | 3 | 재시도 초과 메시지 큐 |

## ⚠️ 주의 사항

### 1. 데이터베이스 파일 관리
- SQLite는 파일 기반 데이터베이스입니다
- `Cache=Shared` 옵션을 사용하여 다중 연결을 지원하세요
- 프로덕션 환경에서는 적절한 백업 전략을 수립하세요

### 2. WAL 모드
- 라이브러리는 자동으로 WAL 모드를 활성화합니다
- WAL 파일 (`*.db-wal`, `*.db-shm`)이 생성됩니다
- 데이터베이스 이동 시 이 파일들도 함께 이동해야 합니다

### 3. 스키마 변경 호환성
- 이전 버전의 스키마와 호환되지 않습니다
- 업그레이드 시 기존 `.db` 파일을 삭제하고 새로 생성해야 합니다
- 중요 데이터는 업그레이드 전 백업하세요

### 4. 동시성 제한
- SQLite는 단일 파일 기반이므로 높은 동시성에는 적합하지 않습니다
- 고성능이 필요한 경우 SQL Server Transport를 사용하세요

### 5. SQL Server와의 차이점
- Stored Procedure 대신 인라인 SQL 사용
- GUID는 TEXT로 저장 (BLOB 대신)
- DateTime은 TEXT로 저장

## 변경 히스토리

### v1.0.0 (2026-01-20)
- **초기 릴리스**
- SQL Server Transport 기반으로 SQLite 구현
- Message/MessageDelivery 테이블 분리 (SQL Server 구조 동일)
- Dapper TypeHandler 추가 (Guid, DateTimeOffset, Uri)
- Queue Type (Normal, Error, DeadLetter) 지원
- QueueMetric 테이블 추가
- WAL 모드 자동 활성화

### 개발 히스토리
1. **SQLite SQL 문법 오류 수정** - `DELETE...LIMIT` → rowid 서브쿼리
2. **Dapper 다중 쿼리 문제 해결** - UPDATE/SELECT 분리 실행
3. **예외 처리 강화** - SqliteDbConnectionContext에 try-catch 추가
4. **Message/MessageDelivery 분리** - SQL Server 구조와 동일하게 변경
5. **TypeHandler 추가** - Guid, DateTimeOffset, Uri 지원

## 라이선스

Apache License 2.0

## 관련 링크

- [MassTransit 공식 문서](https://masstransit.io)
- [MassTransit SQL Transport](https://masstransit.io/documentation/transports/sql)
- [MassTransit GitHub](https://github.com/MassTransit/MassTransit)
