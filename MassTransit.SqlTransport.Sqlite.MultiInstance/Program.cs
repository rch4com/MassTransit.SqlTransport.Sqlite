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

// Shared message contracts
public record PingMessage(string InstanceId, int MessageNumber, DateTime SentAt);
public record PongMessage(string OriginalInstanceId, string ResponderInstanceId, int MessageNumber, DateTime SentAt);

// Ping Consumer - responds to Ping with Pong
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
            // Ignore messages from self
            return;
        }
        
        _logger.LogInformation("🏓 [{Instance}] Received PING #{Num} from {Sender}", 
            _instanceId, ping.MessageNumber, ping.InstanceId);

        // Respond with Pong
        await context.Publish(new PongMessage(
            ping.InstanceId,
            _instanceId,
            ping.MessageNumber,
            DateTime.UtcNow
        ));
    }
}

// Pong Consumer - receives Pong responses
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
            // This pong wasn't for us
            return Task.CompletedTask;
        }
        
        var roundTrip = DateTime.UtcNow - pong.SentAt;
        _logger.LogInformation("✅ [{Instance}] Received PONG #{Num} from {Responder} (round-trip: {Ms:F2}ms)", 
            _instanceId, pong.MessageNumber, pong.ResponderInstanceId, roundTrip.TotalMilliseconds);
        
        return Task.CompletedTask;
    }
}

// Service that sends periodic Ping messages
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
        await Task.Delay(2000, stoppingToken); // Wait for startup
        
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
            
            // Store in SQLite for persistence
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

// Simple class to hold instance info
public class InstanceInfo
{
    public string InstanceId { get; }
    
    public InstanceInfo(string? customId = null)
    {
        InstanceId = customId ?? $"Instance-{Guid.NewGuid().ToString()[..8]}";
    }
}

// SQLite store initializer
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
        
        // Allow custom instance ID via args
        string? customInstanceId = args.Length > 0 ? args[0] : null;
        
        // Use shared database file for multi-instance communication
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
                // Register instance info
                services.AddSingleton(new InstanceInfo(customInstanceId));
                
                // Configure SQLite message store with shared database
                var options = new SqliteTransportOptions 
                { 
                    ConnectionString = $"Data Source={absoluteDbPath}",
                    PollingInterval = TimeSpan.FromMilliseconds(100)
                };
                services.AddSingleton(options);
                services.AddSingleton<ISqliteMessageStore, SqliteMessageStore>();
                
                // Configure MassTransit
                services.AddMassTransit(x =>
                {
                    x.AddConsumer<PingConsumer>();
                    x.AddConsumer<PongConsumer>();
                    
                    x.UsingInMemory((context, cfg) =>
                    {
                        cfg.ConfigureEndpoints(context);
                    });
                });
                
                // Background services
                services.AddHostedService<SqliteInitializerService>();
                services.AddHostedService<PingSenderService>();
            })
            .Build();

        await host.RunAsync();
    }
}
