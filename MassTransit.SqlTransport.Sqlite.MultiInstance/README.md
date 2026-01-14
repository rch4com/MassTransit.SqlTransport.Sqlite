# Multi-Instance Sample

이 샘플은 여러 인스턴스 간의 메시지 교환을 테스트합니다.

## 실행 방법

### 터미널 1
```bash
cd MassTransit.SqlTransport.Sqlite.MultiInstance
dotnet run -- Instance-A
```

### 터미널 2 (새 터미널)
```bash
cd MassTransit.SqlTransport.Sqlite.MultiInstance
dotnet run -- Instance-B
```

## 동작 방식

1. 각 인스턴스는 3초마다 **PING** 메시지를 발행합니다
2. 다른 인스턴스가 PING을 받으면 **PONG**으로 응답합니다
3. SQLite 데이터베이스 파일(`shared_messages.db`)을 공유합니다

## 예상 출력

```
Instance-A:
📤 [Instance-A] Sending PING #1...
🏓 [Instance-A] Received PING #1 from Instance-B
✅ [Instance-A] Received PONG #1 from Instance-B (round-trip: 5.23ms)

Instance-B:
🏓 [Instance-B] Received PING #1 from Instance-A
📤 [Instance-B] Sending PING #1...
✅ [Instance-B] Received PONG #1 from Instance-A (round-trip: 4.87ms)
```
