# MassTransit.SqlTransport.Sqlite.Sample

MassTransit과 SQLite 전송 라이브러리의 기본적인 사용법을 보여주는 단일 인스턴스 샘플 프로젝트입니다.

## 개요

이 프로젝트는 주문(Order) 제출 및 처리 시나리오를 시뮬레이션합니다. 메시지는 `InMemory` 전송을 사용하면서, 동시에 `ISqliteMessageStore`를 통해 로컬 SQLite 데이터베이스(`sample_messages.db`)에 영속적으로 저장됩니다.

## 주요 기능

- **OrderSubmitterService**: 백그라운드에서 임의의 주문(`OrderSubmitted`)을 생성하고 발행합니다.
- **OrderSubmittedConsumer**: 주문 메시지를 수신하여 처리하고 완료 이벤트(`OrderProcessed`)를 발행합니다.
- **OrderProcessedConsumer**: 주문 처리 완료 이벤트를 수신하여 로그를 남깁니다.
- **SQLite 저장**: 모든 메시지는 발행 전에 SQLite DB에 저장되어 기록(Audit) 또는 Outbox 패턴 구현의 기초가 됩니다.

## 실행 방법

1. 프로젝트 디렉터리에서 다음 명령어를 실행합니다:
   ```bash
   dotnet run
   ```
2. 콘솔 로그를 통해 주문이 제출되고 처리되는 과정을 확인합니다.

### 로그 예시
```
📤 Submitting Order ac12... for Alice...
📦 Processing Order ac12... from Alice for $120.50
✅ Order ac12... processed successfully!
🎉 Order ac12... was processed at 2024-03-20T10:00:05
```

## 구성 요소

- `Program.cs`: 전체 애플리케이션 구성 및 DI 컨테이너 설정.
- `OrderSubmitted` / `OrderProcessed`: 메시지 레코드(Contract).
- `SqliteMessageStore`: 메시지 영속성을 담당하는 핵심 컴포넌트 (라이브러리 사용).
