# MassTransit.SqlTransport.Sqlite.MultiInstance

여러 애플리케이션 인스턴스가 공유 SQLite 데이터베이스를 사용하여 통신하는 방법을 보여주는 예제 프로젝트입니다.

## 개요

이 샘플은 각 인스턴스가 고유 식별자(Instance ID)를 가지고, 공유된 데이터베이스(`shared_messages.db`)를 통해 Ping/Pong 메시지를 주고받는 시나리오를 구현합니다.

## 주요 기능

- **다중 인스턴스 통신**: 여러 프로세스가 하나의 SQLite DB를 공유 메시지 버스로 사용합니다.
- **Ping/Pong 패턴**:
    - **PingSenderService**: 주기적으로 `PingMessage`를 발행합니다.
    - **PingConsumer**: 다른 인스턴스에서 온 Ping에 대해 `PongMessage`로 응답합니다.
    - **PongConsumer**: 자신에게 돌아온 Pong 응답을 받아 왕복(Round-trip) 시간을 계산합니다.
- **자가 메시지 무시**: 자신이 보낸 Ping 메시지는 처리하지 않도록 필터링합니다.

## 실행 방법

1. 프로젝트를 빌드합니다.
2. 터미널을 열고 첫 번째 인스턴스를 실행합니다:
   ```bash
   dotnet run -- InstanceA
   ```
3. 새 터미널을 열고 두 번째 인스턴스를 실행합니다:
   ```bash
   dotnet run -- InstanceB
   ```
4. 두 인스턴스가 서로 Ping과 Pong 메시지를 주고받는 로그를 확인합니다.

### 로그 예시
```
[InstanceA] 🏓 [InstanceA] Received PING #1 from InstanceB
[InstanceA] ✅ [InstanceA] Received PONG #1 from InstanceB (round-trip: 15.20ms)
```

## 구조

- `Program.cs`: 호스트 설정, MassTransit 구성 및 SQLite 저장소 등록.
- `InstanceInfo`: 해당 프로세스의 고유 ID 관리.
- `PingSenderService`: 주기적 메시지 발행 백그라운드 서비스.
- `SqliteInitializerService`: 시작 시 DB 테이블 초기화.
