using Microsoft.Data.Sqlite;

namespace MassTransit.Comprehensive.Consumer.Network;

/// <summary>
/// SQLite 데이터베이스 설정 및 초기화
/// </summary>
public static class DatabaseSetup
{
    /// <summary>
    /// MassTransit용 데이터베이스 파일명 (Publisher와 공유)
    /// </summary>
    public const string MassTransitDbFile = "masstransit.db";

    /// <summary>
    /// 로그용 데이터베이스 파일명
    /// </summary>
    public const string LogsDbFile = "logs_network.db";

    /// <summary>
    /// 로그 데이터베이스를 초기화하고 WAL 모드를 활성화합니다
    /// </summary>
    public static void InitializeLogsDb()
    {
        var connectionString = $"Data Source={LogsDbFile}";
        
        using var connection = new SqliteConnection(connectionString);
        connection.Open();

        // WAL 모드 활성화
        using var walCommand = connection.CreateCommand();
        walCommand.CommandText = "PRAGMA journal_mode=WAL;";
        walCommand.ExecuteNonQuery();

        // 로그 테이블 생성
        using var createTableCommand = connection.CreateCommand();
        createTableCommand.CommandText = @"
            CREATE TABLE IF NOT EXISTS MessageLogs (
                Id INTEGER PRIMARY KEY AUTOINCREMENT,
                MessageId TEXT NOT NULL,
                Timestamp TEXT NOT NULL,
                Channel TEXT NOT NULL,
                Content TEXT NOT NULL,
                ReceivedAt TEXT NOT NULL
            );
        ";
        createTableCommand.ExecuteNonQuery();

        Console.WriteLine($"✓ [Network] Logs DB 초기화 완료: {LogsDbFile} (WAL 모드, 테이블 생성)");
    }

    /// <summary>
    /// 로그 DB 연결 문자열을 반환합니다
    /// </summary>
    public static string GetLogsConnectionString() => $"Data Source={LogsDbFile}";

    /// <summary>
    /// MassTransit DB 연결 문자열을 반환합니다
    /// </summary>
    public static string GetMassTransitConnectionString() => $"Data Source={MassTransitDbFile}";
}
