# MassTransit.SqlTransport.Sqlite.Tests

`MassTransit.SqlTransport.Sqlite` 라이브러리의 기능을 검증하는 단위 테스트(Unit Tests) 프로젝트입니다.

## 개요

xUnit을 사용하여 작성되었으며, SQLite의 인메모리 모드(`:memory:`)를 활용하여 빠르고 격리된 테스트 환경을 제공합니다.

## 테스트 범위

`SqliteMessageStoreTests.cs` 파일은 다음 주요 기능을 테스트합니다:

- **StoreMessage_ShouldPersistMessage**: 메시지가 정상적으로 저장되고 조회되는지 검증합니다.
- **GetPendingMessages_ShouldReturnPendingOnly**: 대기 중(`Pending`)인 메시지만 올바르게 조회되는지 확인합니다. 처리된 메시지는 제외되어야 합니다.
- **MarkAsProcessed_ShouldUpdateStatus**: 메시지 처리 완료 시 상태가 `Processed`로 업데이트되고 처리 시간이 기록되는지 확인합니다.
- **MarkAsFailed_ShouldUpdateStatusAndError**: 처리 실패 시 상태가 `Failed`로 변경되고 에러 메시지 및 재시도 횟수가 업데이트되는지 확인합니다.

## 실행 방법

프로젝트 루트 또는 테스트 프로젝트 디렉터리에서 다음 명령어를 실행합니다:

```bash
dotnet test
```

## 기술 스택

- **xUnit**: 테스트 프레임워크
- **Microsoft.Data.Sqlite**: 인메모리 SQLite DB 사용
