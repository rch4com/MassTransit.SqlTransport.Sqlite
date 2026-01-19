using System;
using System.Threading;
using System.Threading.Tasks;
using MassTransit;
using MassTransit.Scheduling;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Quartz;

namespace MassTransit.Quartz.Sample
{
    public class Program
    {
        public static async Task Main(string[] args)
        {
            var host = Host.CreateDefaultBuilder(args)
                .ConfigureServices(services =>
                {
                    services.AddQuartz(q =>
                    {
                        q.UseMicrosoftDependencyInjectionJobFactory();
                    });

                    services.AddQuartzHostedService(opt =>
                    {
                        opt.WaitForJobsToComplete = true;
                    });

                    services.AddMassTransit(x =>
                    {
                        x.AddConsumer<PingConsumer>();

                        x.UsingInMemory((context, cfg) =>
                        {
                            cfg.ConfigureEndpoints(context);
                        });
                    });

                    services.AddHostedService<ScheculeService>();
                })
                .Build();

            await host.RunAsync();
        }
    }

    public class ScheculeService : BackgroundService
    {
        private readonly IBus _bus;

        public ScheculeService(IBus bus)
        {
            _bus = bus;
        }

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            await Task.Delay(1000, stoppingToken);

            // var scheduler = _bus.CreateMessageScheduler(new Uri("queue:quartz"));
            
            var schedule = new MyRecurringSchedule
            {
                CronExpression = "0 * * ? * *", // Every minute
                ScheduleId = "EveryMinute",
                ScheduleGroup = "Default",
                StartTime = DateTimeOffset.UtcNow,
                MisfirePolicy = MissedEventPolicy.Skip,
                Description = "Every minute ping",
                TimeZoneId = TimeZoneInfo.Utc.Id
            };

            await _bus.ScheduleRecurringSend(new Uri("queue:ping"), schedule, new PingMessage { Text = "Quartz Ping" }, stoppingToken);

            Console.WriteLine("Scheduled recurring message every minute.");
        }
    }

    public class MyRecurringSchedule : RecurringSchedule
    {
        public string ScheduleId { get; set; }
        public string ScheduleGroup { get; set; }
        public string CronExpression { get; set; }
        public DateTimeOffset StartTime { get; set; }
        public DateTimeOffset? EndTime { get; set; }
        public string Description { get; set; }
        public MissedEventPolicy MisfirePolicy { get; set; }
        public string TimeZoneId { get; set; }
    }

    public class PingMessage
    {
        public string Text { get; set; } = string.Empty;
    }

    public class PingConsumer : IConsumer<PingMessage>
    {
        public Task Consume(ConsumeContext<PingMessage> context)
        {
            Console.WriteLine($"[Quartz] Received: {context.Message.Text} at {DateTime.Now}");
            return Task.CompletedTask;
        }
    }
}
