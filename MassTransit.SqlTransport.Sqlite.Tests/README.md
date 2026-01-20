# MassTransit.SqlTransport.Sqlite.Tests

MassTransit.SqlTransport.Sqlite 라이브러리의 테스트 프로젝트입니다.

## 개요

이 프로젝트는 SQLite Transport 라이브러리의 기능을 검증하기 위한 단위 테스트와 통합 테스트를 포함합니다.

## 테스트 구성

### 테스트 클래스

| 클래스 | 설명 | 테스트 수 |
|--------|------|----------|
| `SqliteIntegrationTests` | MassTransit 통합 테스트 | 1 |
| `SqliteMessageStoreTests` | 메시지 저장소 단위 테스트 | 4 |

### 테스트 목록

#### SqliteIntegrationTests
- `Should_Support_Publish_and_Consume` - 메시지 발행 및 소비 통합 테스트

#### SqliteMessageStoreTests
- `StoreMessage_ShouldPersistMessage` - 메시지 저장 테스트
- `GetPendingMessages_ShouldReturnPendingOnly` - 대기 메시지 조회 테스트
- `MarkAsProcessed_ShouldUpdateStatus` - 처리 완료 상태 업데이트 테스트
- `MarkAsFailed_ShouldUpdateStatusAndError` - 실패 상태 업데이트 테스트

## 사용법

### 전체 테스트 실행

```bash
cd MassTransit.SqlTransport.Sqlite.Tests
dotnet test
```

### 특정 Framework 테스트

```bash
dotnet test -f net8.0
dotnet test -f net9.0
dotnet test -f net10.0
```

### 특정 테스트만 실행

```bash
# 통합 테스트만 실행
dotnet test --filter "FullyQualifiedName~SqliteIntegrationTests"

# 메시지 저장소 테스트만 실행
dotnet test --filter "FullyQualifiedName~SqliteMessageStoreTests"

# 특정 테스트 하나만 실행
dotnet test --filter "FullyQualifiedName=MassTransit.SqlTransport.Sqlite.Tests.SqliteIntegrationTests.Should_Support_Publish_and_Consume"
```

### 자세한 로그 출력

```bash
dotnet test --logger "console;verbosity=detailed"
```

### TRX 결과 파일 생성

```bash
dotnet test --logger "trx;logfilename=results.trx"
```

## 테스트 환경

### 지원 Framework
- .NET 8.0
- .NET 9.0
- .NET 10.0

### 의존성
- xUnit 2.9+
- xUnit.runner.visualstudio
- Microsoft.NET.Test.Sdk

## ⚠️ 주의 사항

### 1. 테스트 격리
- 테스트는 `[Collection("SqliteIntegration")]`으로 순차 실행됩니다
- xUnit의 병렬 실행으로 인한 테스트 간 간섭을 방지합니다

### 2. 데이터베이스 파일
- 통합 테스트는 `masstransit_test.db` 파일을 사용합니다
- 테스트 전에 기존 DB 파일을 삭제하는 것이 좋습니다
  ```bash
  Remove-Item *.db* -ErrorAction SilentlyContinue
  ```

### 3. 메시지 스토어 테스트
- `SqliteMessageStoreTests`는 in-memory 데이터베이스를 사용합니다
- 파일 기반 DB와 독립적으로 실행됩니다

### 4. TaskCompletionSource 재사용
- `PingConsumer`는 static `TaskCompletionSource`를 사용합니다
- 각 테스트 전에 `PingConsumer.Reset()`이 호출됩니다
- 테스트 추가 시 이 패턴을 따라야 합니다

### 5. 타임아웃 설정
- 통합 테스트는 10초 타임아웃을 가집니다
- 느린 환경에서는 타임아웃을 늘려야 할 수 있습니다

## 테스트 추가 가이드

### 새 통합 테스트 추가

```csharp
[Collection("SqliteIntegration")]
public class MyNewTests
{
    [Fact]
    public async Task My_New_Test()
    {
        // 테스트 코드
    }
}
```

### 새 Consumer 추가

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

## 변경 히스토리

### 2026-01-20
- **통합 테스트 추가** - `Should_Support_Publish_and_Consume`
- **테스트 격리 수정** - `[Collection]` 특성 추가
- **PingConsumer Reset 패턴** 도입
- **디버그 로그 추가** - 메시지 ID 출력

### 테스트 관련 버그 수정
1. **Static TaskCompletionSource 문제** - Reset() 메서드 추가
2. **xUnit 병렬 실행 문제** - Collection으로 순차 실행
3. **DB 검사 코드 수정** - Message/MessageDelivery 분리 스키마 반영

## 라이선스

Apache License 2.0
