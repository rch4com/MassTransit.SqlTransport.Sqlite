using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using MassTransit;
using MassTransit.SqlTransport.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace MassTransit.SqlTransport.Sqlite.MultiInstance;

// 공유 메시지 계약 (Shared message contracts)
public record PingMessage(string InstanceId, int MessageNumber, DateTime SentAt);
public record PongMessage(string OriginalInstanceId, string ResponderInstanceId, int MessageNumber, DateTime SentAt);

// Ping 소비자 - Ping에 대해 Pong으로 응답
public class PingConsumer : IConsumer<PingMessage>
{
    private readonly ILogger<PingConsumer> _logger;
    private readonly string _instanceId;

    public PingConsumer(ILogger<PingConsumer> logger, InstanceInfo instanceInfo)
    {
        _logger = logger;
        _instanceId = instanceInfo.InstanceId;
    }

    public async Task Consume(ConsumeContext<PingMessage> context)
    {
        var ping = context.Message;
        
        if (ping.InstanceId == _instanceId)
        {
            // 자신의 메시지는 무시
            return;
        }
        
        _logger.LogInformation("🏓 [{Instance}] Received PING #{Num} from {Sender}", 
            _instanceId, ping.MessageNumber, ping.InstanceId);

        // Pong으로 응답
        await context.Publish(new PongMessage(
            ping.InstanceId,
            _instanceId,
            ping.MessageNumber,
            DateTime.UtcNow
        ));
    }
}

// Pong 소비자 - Pong 응답 수신
public class PongConsumer : IConsumer<PongMessage>
{
    private readonly ILogger<PongConsumer> _logger;
    private readonly string _instanceId;

    public PongConsumer(ILogger<PongConsumer> logger, InstanceInfo instanceInfo)
    {
        _logger = logger;
        _instanceId = instanceInfo.InstanceId;
    }

    public Task Consume(ConsumeContext<PongMessage> context)
    {
        var pong = context.Message;
        
        if (pong.OriginalInstanceId != _instanceId)
        {
            // 우리를 위한 Pong이 아님
            return Task.CompletedTask;
        }
        
        var roundTrip = DateTime.UtcNow - pong.SentAt;
        _logger.LogInformation("✅ [{Instance}] Received PONG #{Num} from {Responder} (round-trip: {Ms:F2}ms)", 
            _instanceId, pong.MessageNumber, pong.ResponderInstanceId, roundTrip.TotalMilliseconds);
        
        return Task.CompletedTask;
    }
}

// 주기적으로 Ping 메시지를 보내는 서비스
public class PingSenderService : BackgroundService
{
    private readonly ILogger<PingSenderService> _logger;
    private readonly IBus _bus;
    private readonly ISqliteMessageStore _messageStore;
    private readonly string _instanceId;

    public PingSenderService(
        ILogger<PingSenderService> logger, 
        IBus bus, 
        ISqliteMessageStore messageStore,
        InstanceInfo instanceInfo)
    {
        _logger = logger;
        _bus = bus;
        _messageStore = messageStore;
        _instanceId = instanceInfo.InstanceId;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await Task.Delay(2000, stoppingToken); // 시작 대기
        
        _logger.LogInformation("================================================");
        _logger.LogInformation("  Multi-Instance Sample - Instance: {Id}", _instanceId);
        _logger.LogInformation("================================================");
        _logger.LogInformation("Sending PING messages every 3 seconds...");
        _logger.LogInformation("Run another instance to see message exchange!");
        _logger.LogInformation("");
        
        int messageNum = 0;
        
        while (!stoppingToken.IsCancellationRequested)
        {
            messageNum++;
            
            var ping = new PingMessage(_instanceId, messageNum, DateTime.UtcNow);
            
            _logger.LogInformation("📤 [{Instance}] Sending PING #{Num}...", _instanceId, messageNum);
            
            // 영속성을 위해 SQLite에 저장
            await _messageStore.StoreMessageAsync(new StoredMessage
            {
                QueueName = "ping",
                MessageType = nameof(PingMessage),
                Body = JsonSerializer.Serialize(ping)
            });

            await _bus.Publish(ping, stoppingToken);
            
            await Task.Delay(3000, stoppingToken);
        }
    }
}

// 인스턴스 정보를 보관하는 간단한 클래스
public class InstanceInfo
{
    public string InstanceId { get; }
    
    public InstanceInfo(string? customId = null)
    {
        InstanceId = customId ?? $"Instance-{Guid.NewGuid().ToString()[..8]}";
    }
}

// SQLite 저장소 초기화기
public class SqliteInitializerService : IHostedService
{
    private readonly ISqliteMessageStore _messageStore;
    private readonly ILogger<SqliteInitializerService> _logger;
    private readonly string _instanceId;

    public SqliteInitializerService(
        ISqliteMessageStore messageStore, 
        ILogger<SqliteInitializerService> logger,
        InstanceInfo instanceInfo)
    {
        _messageStore = messageStore;
        _logger = logger;
        _instanceId = instanceInfo.InstanceId;
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        _logger.LogInformation("🔧 [{Instance}] Initializing SQLite message store...", _instanceId);
        await _messageStore.InitializeAsync();
        _logger.LogInformation("✅ [{Instance}] SQLite ready!", _instanceId);
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}

class Program
{
    static async Task Main(string[] args)
    {
        Console.OutputEncoding = System.Text.Encoding.UTF8;
        
        // args를 통해 사용자 지정 인스턴스 ID 허용
        string? customInstanceId = args.Length > 0 ? args[0] : null;
        
        // 다중 인스턴스 통신을 위해 공유 데이터베이스 파일 사용
        var dbPath = Path.Combine(
            Path.GetDirectoryName(typeof(Program).Assembly.Location) ?? ".",
            "..", "..", "..", "..", "shared_messages.db"
        );
        var absoluteDbPath = Path.GetFullPath(dbPath);
        
        Console.WriteLine($"Using database: {absoluteDbPath}");
        
        var host = Host.CreateDefaultBuilder(args)
            .ConfigureLogging(logging =>
            {
                logging.ClearProviders();
                logging.AddConsole();
                logging.SetMinimumLevel(LogLevel.Information);
                logging.AddFilter("Microsoft", LogLevel.Warning);
                logging.AddFilter("MassTransit", LogLevel.Warning);
            })
            .ConfigureServices((context, services) =>
            {
                // 인스턴스 정보 등록
                services.AddSingleton(new InstanceInfo(customInstanceId));
                
                // 공유 데이터베이스로 SQLite 메시지 저장소 구성
                var options = new SqliteTransportOptions 
                { 
                    ConnectionString = $"Data Source={absoluteDbPath}",
                    PollingInterval = TimeSpan.FromMilliseconds(100)
                };
                services.AddSingleton(options);
                services.AddSingleton<ISqliteMessageStore, SqliteMessageStore>();
                
                // MassTransit 구성
                services.AddMassTransit(x =>
                {
                    x.AddConsumer<PingConsumer>();
                    x.AddConsumer<PongConsumer>();
                    
                    x.UsingInMemory((context, cfg) =>
                    {
                        cfg.ConfigureEndpoints(context);
                    });
                });
                
                // 백그라운드 서비스
                services.AddHostedService<SqliteInitializerService>();
                services.AddHostedService<PingSenderService>();
            })
            .Build();

        await host.RunAsync();
    }
}
