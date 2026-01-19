using MassTransit;
using MassTransit.Comprehensive.Consumer.IPC;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using MassTransit.SqlTransport.Sqlite;

Console.WriteLine("=== MassTransit Consumer [IPC] (멀티 프로세스) ===\n");

// 로그 데이터베이스 초기화
DatabaseSetup.InitializeLogsDb();
Console.WriteLine();

var builder = Host.CreateDefaultBuilder(args);

builder.ConfigureServices((context, services) =>
{
    // MassTransit 설정 (SqlTransport.Sqlite 사용 - Publisher와 DB 공유)
    services.AddMassTransit(x =>
    {
        // Consumer 등록
        x.AddConsumer<ScheduledMessageConsumer>();

        x.UsingSqlite((ctx, cfg) =>
        {
            // Publisher와 같은 SQLite DB 파일 사용
            cfg.Host(DatabaseSetup.GetMassTransitConnectionString());

            // IPC 전용 큐로 Consumer 엔드포인트 설정
            cfg.ReceiveEndpoint("ipc-consumer-queue", e =>
            {
                e.ConfigureConsumer<ScheduledMessageConsumer>(ctx);
            });
        });
    });
});

var host = builder.Build();

Console.WriteLine("🚀 [IPC Consumer] 시작...");
Console.WriteLine("📊 Publisher와 같은 SQLite DB 파일 공유 (masstransit.db)");
Console.WriteLine("📬 큐: ipc-consumer-queue");
Console.WriteLine("⏹️  종료하려면 Ctrl+C를 누르세요\n");

await host.RunAsync();
