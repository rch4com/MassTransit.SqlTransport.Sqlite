using Hangfire;
using Hangfire.Storage.SQLite;
using MassTransit;
using MassTransit.Comprehensive.Publisher;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

Console.WriteLine("=== MassTransit + Hangfire Publisher (멀티 프로세스) ===\n");

// 데이터베이스 초기화 (Hangfire, MassTransit - SQLite WAL 모드)
DatabaseSetup.InitializeAllDatabases();
Console.WriteLine();

var builder = Host.CreateDefaultBuilder(args);

builder.ConfigureServices((context, services) =>
{
    // MassTransit 설정 (SqlTransport.Sqlite 사용 - IPC/Network 공유)
    services.AddMassTransit(x =>
    {
        x.UsingSqlServer((ctx, cfg) =>
        {
            // SQLite 연결 문자열 사용
            cfg.Host(DatabaseSetup.GetMassTransitConnectionString());
        });
    });

    // Hangfire 설정 (SQLite Storage 사용)
    services.AddHangfire(configuration => configuration
        .SetDataCompatibilityLevel(CompatibilityLevel.Version_180)
        .UseSimpleAssemblyNameTypeSerializer()
        .UseRecommendedSerializerSettings()
        .UseSQLiteStorage(DatabaseSetup.GetHangfireConnectionString()));

    // Hangfire 서버 추가
    services.AddHangfireServer();

    // MessagePublisherJob 등록
    services.AddScoped<MessagePublisherJob>();
});

var host = builder.Build();

// Hangfire 반복 작업 등록 (1분마다 IPC/Network 채널로 각각 발행)
using (var scope = host.Services.CreateScope())
{
    var recurringJobManager = scope.ServiceProvider.GetRequiredService<IRecurringJobManager>();
    
    // IPC 채널: 1분마다 메시지 발행
    recurringJobManager.AddOrUpdate<MessagePublisherJob>(
        "publish-to-ipc",
        job => job.PublishToIpcChannel(),
        Cron.MinuteInterval(1));

    // Network 채널: 1분마다 메시지 발행
    recurringJobManager.AddOrUpdate<MessagePublisherJob>(
        "publish-to-network",
        job => job.PublishToNetworkChannel(),
        Cron.MinuteInterval(1));

    Console.WriteLine("⏰ Hangfire 반복 작업 등록 완료:");
    Console.WriteLine("   - IPC 채널: 1분마다 메시지 발행");
    Console.WriteLine("   - Network 채널: 1분마다 메시지 발행\n");
}

Console.WriteLine("🚀 Publisher 시작...");
Console.WriteLine("📊 같은 SQLite DB를 공유하는 IPC/Network Consumer를 별도로 실행하세요");
Console.WriteLine("⏹️  종료하려면 Ctrl+C를 누르세요\n");

await host.RunAsync();
