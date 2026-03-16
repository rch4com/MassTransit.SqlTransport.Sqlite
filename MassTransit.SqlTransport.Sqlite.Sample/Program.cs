using System;
using System.Threading;
using System.Threading.Tasks;
using MassTransit;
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

    public OrderSubmitterService(ILogger<OrderSubmitterService> logger, IBus bus)
    {
        _logger = logger;
        _bus = bus;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // 버스 시작 대기
        await Task.Delay(2000, stoppingToken);
        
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
            
            // MassTransit SQLite Transport를 통해 발행 (자동 영속성)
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
        try 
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
                    // SQLite 트랜스포트로 MassTransit 구성
                    services.AddMassTransit(x =>
                    {
                        x.AddConsumer<OrderSubmittedConsumer>();
                        x.AddConsumer<OrderProcessedConsumer>();
                        
                        x.UsingSqlite("Data Source=sample_messages.db", (context, cfg) =>
                        {
                            cfg.ConfigureEndpoints(context);
                        });
                    });
                    
                    // 데이터베이스 자동 초기화
                    services.AddSqliteMigrationHostedService(create: true, delete: false);
                    
                    // 백그라운드 서비스 추가
                    services.AddHostedService<OrderSubmitterService>();
                })
                .Build();

            await host.RunAsync();
        }
        catch (OperationCanceledException)
        {
            // 정상 종료 (Ctrl+C)
        }
        catch (Exception ex)
        {
            await System.IO.File.WriteAllTextAsync("error_log.txt", ex.ToString());
            Console.WriteLine(ex);
        }
    }
}
