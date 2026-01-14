using System;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using MassTransit;
using MassTransit.SqlTransport.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace MassTransit.SqlTransport.Sqlite.Sample;

// 메시지 계약 (Message contracts)
public record OrderSubmitted(Guid OrderId, string CustomerName, decimal Total, DateTime SubmittedAt);
public record OrderProcessed(Guid OrderId, DateTime ProcessedAt);

// 소비자 (Consumer)
public class OrderSubmittedConsumer : IConsumer<OrderSubmitted>
{
    private readonly ILogger<OrderSubmittedConsumer> _logger;

    public OrderSubmittedConsumer(ILogger<OrderSubmittedConsumer> logger)
    {
        _logger = logger;
    }

    public async Task Consume(ConsumeContext<OrderSubmitted> context)
    {
        var order = context.Message;
        _logger.LogInformation("📦 Processing Order {OrderId} from {Customer} for {Total:C}", 
            order.OrderId, order.CustomerName, order.Total);

        // 처리 시뮬레이션
        await Task.Delay(500);

        // 완료 이벤트 발행
        await context.Publish(new OrderProcessed(order.OrderId, DateTime.UtcNow));
        
        _logger.LogInformation("✅ Order {OrderId} processed successfully!", order.OrderId);
    }
}

public class OrderProcessedConsumer : IConsumer<OrderProcessed>
{
    private readonly ILogger<OrderProcessedConsumer> _logger;

    public OrderProcessedConsumer(ILogger<OrderProcessedConsumer> logger)
    {
        _logger = logger;
    }

    public Task Consume(ConsumeContext<OrderProcessed> context)
    {
        _logger.LogInformation("🎉 Order {OrderId} was processed at {ProcessedAt:O}", 
            context.Message.OrderId, context.Message.ProcessedAt);
        return Task.CompletedTask;
    }
}

// 테스트 메시지를 보내는 백그라운드 서비스
public class OrderSubmitterService : BackgroundService
{
    private readonly ILogger<OrderSubmitterService> _logger;
    private readonly IBus _bus;
    private readonly ISqliteMessageStore _messageStore;

    public OrderSubmitterService(ILogger<OrderSubmitterService> logger, IBus bus, ISqliteMessageStore messageStore)
    {
        _logger = logger;
        _bus = bus;
        _messageStore = messageStore;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // 버스 시작 대기
        await Task.Delay(1000, stoppingToken);
        
        _logger.LogInformation("========================================");
        _logger.LogInformation("  MassTransit.SqlTransport.Sqlite Sample");
        _logger.LogInformation("========================================");
        
        var customers = new[] { "Alice", "Bob", "Charlie", "Diana", "Eve" };
        var random = new Random();
        
        for (int i = 1; i <= 5; i++)
        {
            if (stoppingToken.IsCancellationRequested)
                break;
                
            var order = new OrderSubmitted(
                Guid.NewGuid(),
                customers[random.Next(customers.Length)],
                (decimal)(random.Next(10, 500) + random.NextDouble()),
                DateTime.UtcNow
            );
            
            _logger.LogInformation("📤 Submitting Order {OrderId} for {Customer}...", order.OrderId, order.CustomerName);
            
            // 영속성을 위해 SQLite에 메시지 저장
            await _messageStore.StoreMessageAsync(new StoredMessage
            {
                QueueName = "order-submitted",
                MessageType = nameof(OrderSubmitted),
                Body = JsonSerializer.Serialize(order)
            });

            // MassTransit을 통해 발행
            await _bus.Publish(order, stoppingToken);
            
            await Task.Delay(1500, stoppingToken);
        }
        
        _logger.LogInformation("");
        _logger.LogInformation("✨ All orders submitted! Waiting for processing...");
        _logger.LogInformation("Press Ctrl+C to exit.");
        
        // 메시지 처리를 위해 실행 유지
        while (!stoppingToken.IsCancellationRequested)
        {
            await Task.Delay(1000, stoppingToken);
        }
    }
}

class Program
{
    static async Task Main(string[] args)
    {
        Console.OutputEncoding = System.Text.Encoding.UTF8;
        
        var host = Host.CreateDefaultBuilder(args)
            .ConfigureLogging(logging =>
            {
                logging.ClearProviders();
                logging.AddConsole();
                logging.SetMinimumLevel(LogLevel.Information);
            })
            .ConfigureServices((context, services) =>
            {
                // SQLite 메시지 저장소 구성
                var options = new SqliteTransportOptions 
                { 
                    ConnectionString = "Data Source=sample_messages.db",
                    PollingInterval = TimeSpan.FromMilliseconds(100)
                };
                services.AddSingleton(options);
                services.AddSingleton<ISqliteMessageStore, SqliteMessageStore>();
                
                // InMemory 전송으로 MassTransit 구성
                services.AddMassTransit(x =>
                {
                    x.AddConsumer<OrderSubmittedConsumer>();
                    x.AddConsumer<OrderProcessedConsumer>();
                    
                    x.UsingInMemory((context, cfg) =>
                    {
                        cfg.ConfigureEndpoints(context);
                    });
                });
                
                // 백그라운드 서비스 추가
                services.AddHostedService<SqliteInitializerService>();
                services.AddHostedService<OrderSubmitterService>();
            })
            .Build();

        await host.RunAsync();
    }
}

// 시작 시 SQLite 저장소를 초기화하는 서비스
public class SqliteInitializerService : IHostedService
{
    private readonly ISqliteMessageStore _messageStore;
    private readonly ILogger<SqliteInitializerService> _logger;

    public SqliteInitializerService(ISqliteMessageStore messageStore, ILogger<SqliteInitializerService> logger)
    {
        _messageStore = messageStore;
        _logger = logger;
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        _logger.LogInformation("🔧 Initializing SQLite message store...");
        await _messageStore.InitializeAsync();
        _logger.LogInformation("✅ SQLite message store initialized!");
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
