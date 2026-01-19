using Microsoft.Data.Sqlite;

namespace MassTransit.Comprehensive.Publisher;

/// <summary>
/// SQLite 데이터베이스 초기화 및 설정
/// </summary>
public static class DatabaseSetup
{
    /// <summary>
    /// Hangfire용 데이터베이스 파일명
    /// </summary>
    public const string HangfireDbFile = "hangfire.db";

    /// <summary>
    /// MassTransit용 데이터베이스 파일명 (IPC/Network 공유)
    /// </summary>
    public const string MassTransitDbFile = "masstransit.db";

    /// <summary>
    /// 모든 데이터베이스를 초기화하고 WAL 모드를 활성화합니다
    /// </summary>
    public static void InitializeAllDatabases()
    {
        InitializeHangfireDb();
        InitializeMassTransitDb();
    }

    /// <summary>
    /// Hangfire 데이터베이스를 초기화하고 WAL 모드를 활성화합니다
    /// </summary>
    private static void InitializeHangfireDb()
    {
        var connectionString = $"Data Source={HangfireDbFile}";
        
        using var connection = new SqliteConnection(connectionString);
        connection.Open();

        // WAL 모드 활성화
        using var command = connection.CreateCommand();
        command.CommandText = "PRAGMA journal_mode=WAL;";
        command.ExecuteNonQuery();

        Console.WriteLine($"✓ Hangfire DB 초기화 완료: {HangfireDbFile} (WAL 모드)");
    }

    /// <summary>
    /// MassTransit 데이터베이스를 초기화하고 WAL 모드를 활성화합니다
    /// </summary>
    private static void InitializeMassTransitDb()
    {
        var connectionString = $"Data Source={MassTransitDbFile}";
        
        using var connection = new SqliteConnection(connectionString);
        connection.Open();

        // WAL 모드 활성화
        using var command = connection.CreateCommand();
        command.CommandText = "PRAGMA journal_mode=WAL;";
        command.ExecuteNonQuery();

        Console.WriteLine($"✓ MassTransit DB 초기화 완료: {MassTransitDbFile} (WAL 모드)");
    }

    /// <summary>
    /// Hangfire DB 연결 문자열을 반환합니다
    /// </summary>
    public static string GetHangfireConnectionString() => $"Data Source={HangfireDbFile}";

    /// <summary>
    /// MassTransit DB 연결 문자열을 반환합니다
    /// </summary>
    public static string GetMassTransitConnectionString() => $"Data Source={MassTransitDbFile}";
}
