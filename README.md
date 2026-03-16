# MassTransit SQLite Transport 솔루션

이 솔루션은 MassTransit을 위한 커스텀 SQLite 전송 계층(Transport Layer) 구현체와 이를 활용하는 예제 프로젝트들을 포함하고 있습니다.

## 프로젝트 구성

이 솔루션은 다음과 같은 4개의 프로젝트로 구성되어 있습니다:

### 1. 📚 [MassTransit.SqlTransport.Sqlite](./MassTransit.SqlTransport.Sqlite)
- **핵심 라이브러리**입니다.
- SQLite(`Microsoft.Data.Sqlite`)와 Dapper를 사용하여 메시지를 로컬 파일 데이터베이스에 영속화하는 기능을 제공합니다.
- **주요 개선 사항**:
    - **지능형 재시도 정책**: SQLite의 `database is locked` 에러 발생 시, 점진적 대기 시간(`50ms~1000ms`)을 적용한 재시도 로직을 통해 다중 인스턴스 환경에서의 안정성을 극대화했습니다.
    - **표준 로깅 통합**: 내부 `Console` 출력을 제거하고 MassTransit의 `LogContext`와 통합하여 Serilog, NLog 등 표준 로거를 통한 체계적인 로깅을 지원합니다.
- MassTransit의 InMemory 전송과 함께 사용되어 메시지의 안정적인 저장과 Outbox 패턴 구현을 돕습니다.

### 2. 🚀 [MassTransit.SqlTransport.Sqlite.Sample](./MassTransit.SqlTransport.Sqlite.Sample)
- **기본 예제 프로젝트**입니다.
- 단일 애플리케이션 내에서 주문(Order) 메시지를 생성하고 처리하는 과정을 보여줍니다.
- 기본적인 설정 방법과 메시지 흐름을 이해하는 데 적합합니다.

### 3. 🔄 [MassTransit.SqlTransport.Sqlite.MultiInstance](./MassTransit.SqlTransport.Sqlite.MultiInstance)
- **다중 인스턴스 예제 프로젝트**입니다.
- 여러 프로세스가 하나의 `shared_messages.db` 파일을 공유하여 서로 통신하는 방법을 시연합니다.
- Ping/Pong 메시지 교환을 통해 경쟁적 소비자(Competing Consumers) 또는 상호 통신 패턴을 테스트할 수 있습니다.

### 4. 🧪 [MassTransit.SqlTransport.Sqlite.Tests](./MassTransit.SqlTransport.Sqlite.Tests)
- **단위 테스트 프로젝트**입니다.
- xUnit을 사용하여 라이브러리의 핵심 로직(메시지 저장, 상태 변경, 조회 등)을 검증합니다.

## 시작하기 (Getting Started)

### 필수 조건
- .NET 10.0 SDK (또는 프로젝트 타겟 버전에 맞는 SDK)

### 빌드
솔루션 루트에서 다음 명령어를 실행하여 전체 프로젝트를 빌드합니다:
```bash
dotnet build
```

### 테스트 실행
```bash
dotnet test
```

### 예제 실행
각 예제 디렉터리로 이동하여 `dotnet run`을 실행하거나, 멀티 인스턴스 테스트의 경우 터미널을 여러 개 열어 실행해 보세요.

```bash
# 기본 샘플 실행
cd MassTransit.SqlTransport.Sqlite.Sample
dotnet run
```