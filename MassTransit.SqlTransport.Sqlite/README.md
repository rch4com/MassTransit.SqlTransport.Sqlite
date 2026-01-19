# MassTransit.SqlTransport.Sqlite

SQLite 기반 MassTransit 메시지 트랜스포트 구현입니다. MassTransit의 SQL Server 트랜스포트와 동일한 패턴을 따르며, 경량 임베디드 데이터베이스로 메시지를 영속화합니다.

## ✨ 주요 기능

- 🗄️ **SQLite 기반 메시지 저장소** - Write-Ahead Logging (WAL) 모드로 동시성 최적화
- 🔄 **완전한 MassTransit 통합** - Send, Publish, Receive 등 모든 메시지 패턴 지원
- 📊 **토픽 및 큐 관리** - 토픽, 큐, 구독 완벽 지원
- ⏱️ **스케줄링 지원** - 지연 전송 및 예약 메시지
- 🔒 **트랜잭션 지원** - ACID 보장 및 재시도 정책
- 🚀 **자동 마이그레이션** - 데이터베이스 스키마 자동 생성
- 📦 **멀티 타겟팅** - .NET 8.0, 9.0, 10.0 지원

## 📥 설치

```bash
dotnet add package MassTransit.SqlTransport.Sqlite
```

## 🚀 빠른 시작

### 1. 기본 설정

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
            
            // SQLite 트랜스포트 사용
            x.UsingSqlite("Data Source=masstransit.db", (context, cfg) =>
            {
                cfg.ConfigureEndpoints(context);
            });
        });
        
        // 데이터베이스 자동 생성
        services.AddSqliteMigrationHostedService(create: true, delete: false);
    })
    .Build();

await host.RunAsync();
```

### 2. 메시지 정의

```csharp
public record OrderSubmitted(Guid OrderId, string CustomerName, decimal Total);
```

### 3. 컨슈머 작성

```csharp
public class OrderConsumer : IConsumer<OrderSubmitted>
{
    public async Task Consume(ConsumeContext<OrderSubmitted> context)
    {
        var order = context.Message;
        Console.WriteLine($"Processing order {order.OrderId} for {order.CustomerName}");
        
        // 비즈니스 로직 처리
        await Task.Delay(100);
        
        // 다른 메시지 발행
        await context.Publish(new OrderProcessed(order.OrderId));
    }
}
```

### 4. 메시지 발행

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
        // 메시지 발행 - SQLite에 자동 저장
        await _bus.Publish(order);
    }
}
```

## 🔧 고급 설정

### 연결 문자열 옵션

```csharp
x.UsingSqlite("Data Source=messages.db;Cache=Shared;Mode=ReadWriteCreate", (context, cfg) =>
{
    // 추가 구성
    cfg.PrefetchCount = 100;
    cfg.ConcurrentMessageLimit = 10;
    
    cfg.ConfigureEndpoints(context);
});
```

### 마이그레이션 옵션

```csharp
services.AddSqliteMigrationHostedService(options =>
{
    options.CreateDatabase = true;      // 데이터베이스 생성
    options.CreateSchema = true;        // 스키마 생성
    options.CreateInfrastructure = true; // 테이블/인덱스 생성
    options.DeleteDatabase = false;     // 기존 DB 삭제 (주의!)
});
```

## 📁 데이터베이스 스키마

SQLite 트랜스포트는 다음 테이블을 자동으로 생성합니다:

- **`transport_queue`** - 큐 정의
- **`transport_topic`** - 토픽 정의
- **`transport_topic_subscription`** - 토픽 간 구독
- **`transport_queue_subscription`** - 토픽→큐 구독
- **`transport_message`** - 메시지 저장소
- **`transport_scheduled_message`** - 예약 메시지

## 🎯 사용 시나리오

### 1. 개발 및 테스트
- 외부 메시지 브로커 없이 로컬 개발
- 통합 테스트에서 메시지 플로우 검증
- CI/CD 파이프라인에서 격리된 테스트 환경

### 2. 경량 애플리케이션
- 단일 인스턴스 애플리케이션
- 임베디드 시스템
- 간단한 백그라운드 작업 처리

### 3. 오프라인 우선 애플리케이션
- 네트워크 없이 동작하는 데스크톱 앱
- 동기화 전까지 로컬 메시지 큐잉

## 📊 성능 특성

- **WAL 모드**: 동시성 향상 (읽기와 쓰기 동시 가능)
- **공유 캐시**: 다중 연결 성능 개선
- **재시도 정책**: SQLite busy/locked 오류 자동 재시도
- **인덱싱**: 우선순위 및 파티션 키 기반 최적화

## 📝 예제

전체 예제는 [Sample 프로젝트](./MassTransit.SqlTransport.Sqlite.Sample)를 참조하세요:

```bash
cd MassTransit.SqlTransport.Sqlite.Sample
dotnet run
```

## 🔄 SQL Server 트랜스포트와 비교

| 기능 | SQLite | SQL Server |
|------|--------|------------|
| 설치 | ⭐ 불필요 (임베디드) | 별도 서버 필요 |
| 성능 | ⭐ 로컬 I/O | 네트워크 오버헤드 |
| 확장성 | 단일 프로세스 | ⭐ 멀티 인스턴스 |
| 동시성 | 제한적 (WAL 모드) | ⭐ 높음 |
| 운영 | ⭐ 간단 | 관리 필요 |
| 사용 사례 | 개발/테스트/경량 앱 | 프로덕션/고가용성 |

## 🏗️ 아키텍처

```
MassTransit.SqlTransport.Sqlite
├── Configuration/               # 확장 메서드 및 구성
│   ├── ISqliteSqlHostConfigurator.cs
│   ├── SqliteBusFactoryConfiguratorExtensions.cs
│   ├── SqliteDbTransportConfigurationExtensions.cs
│   └── SqliteHostConfigurationExtensions.cs
└── SqlTransport/Sqlite/        # 핵심 구현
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

## 🤝 기여

기여를 환영합니다! 이슈를 열거나 Pull Request를 제출해 주세요.

## 📄 라이선스

이 프로젝트는 [Apache License 2.0](LICENSE)에 따라 라이선스가 부여됩니다.

## 🔗 관련 링크

- [MassTransit 공식 문서](https://masstransit.io/)
- [MassTransit SQL Transport](https://masstransit.io/documentation/transports/sql)
- [SQLite 공식 사이트](https://www.sqlite.org/)

## 💡 팁

### WAL 모드 확인
```sql
PRAGMA journal_mode;  -- 결과: wal
```

### 메시지 모니터링
```sql
SELECT queue_id, COUNT(*) as message_count, 
       MIN(enqueue_time) as oldest_message
FROM transport_message
WHERE consumer_id IS NULL
GROUP BY queue_id;
```

### 데이터베이스 최적화
```sql
PRAGMA optimize;
VACUUM;
```

## ⚠️ 주의사항

1. **프로덕션 사용**: 단일 인스턴스 애플리케이션에만 권장
2. **동시성**: 멀티 프로세스 접근 시 WAL 모드로도 제한적
3. **파일 시스템**: 네트워크 드라이브에서 SQLite 사용 주의
4. **백업**: 정기적으로 데이터베이스 파일 백업

## 📞 지원

문제가 발생하거나 질문이 있으시면 [GitHub Issues](https://github.com/rch4com/MassTransit.SqlTransport.Sqlite/issues)에 등록해 주세요.

---

[English Version](./README_EN.md)

