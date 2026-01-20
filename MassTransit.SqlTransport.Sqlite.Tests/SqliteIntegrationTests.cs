using System;
using System.Threading.Tasks;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;
using Xunit.Abstractions;
using MassTransit;

namespace MassTransit.SqlTransport.Sqlite.Tests
{
    public class SqliteIntegrationTests
    {
        private readonly ITestOutputHelper _output;

        public SqliteIntegrationTests(ITestOutputHelper output)
        {
            _output = output;
        }

        [Fact]
        public async Task Should_Support_Publish_and_Consume()
        {
            var services = new ServiceCollection();
            services.AddLogging(builder => builder.AddXUnit(_output));
            services.AddMassTransit(x =>
            {
                x.AddConsumer<PingConsumer>();
                x.UsingSqlite((context, cfg) =>
                {
                     cfg.ConfigureEndpoints(context);
                });
            });
            
            services.AddSqliteMigrationHostedService(create: true);

            var provider = services.BuildServiceProvider();

            try
            {
                // Create schema manually since we are not using a Host
                var migrator = provider.GetRequiredService<ISqlTransportDatabaseMigrator>();
                var options = provider.GetRequiredService<Microsoft.Extensions.Options.IOptions<SqlTransportOptions>>().Value;
                // Ensure options has the connection string if not picked up from configuration
                if (string.IsNullOrEmpty(options.ConnectionString))
                    options.ConnectionString = "Data Source=masstransit_test.db;Cache=Shared";

                await migrator.CreateDatabase(options, default);
                await migrator.CreateInfrastructure(options, default);

                var bus = provider.GetRequiredService<IBusControl>();
                await bus.StartAsync();

                try
                {
                    var id = Guid.NewGuid();
                    await bus.Publish(new PingMessage(id, "Hello SQLite"));

                    var task = PingConsumer.Completed.Task;
                    if (await Task.WhenAny(task, Task.Delay(10000)) != task)
                        throw new TimeoutException("Consumer did not consume message in time");

                    var completed = await task;
                    
                    Assert.Equal(id, completed.Id);
                }
                finally
                {
                    await bus.StopAsync();
                }
            }
            finally
            {
                await provider.DisposeAsync();
                
                // Dump DB stats
                try 
                {
                    using var conn = new Microsoft.Data.Sqlite.SqliteConnection("Data Source=masstransit_test.db");
                    conn.Open();
                    using var cmd = conn.CreateCommand();
                    cmd.CommandText = "SELECT count(*) FROM transport_message";
                    var msgCount = cmd.ExecuteScalar();
                    _output.WriteLine($"Messages in DB: {msgCount}");

                    cmd.CommandText = "SELECT count(*) FROM transport_queue";
                    var qCount = cmd.ExecuteScalar();
                    _output.WriteLine($"Queues in DB: {qCount}");

                    cmd.CommandText = "SELECT count(*) FROM transport_topic";
                    var tCount = cmd.ExecuteScalar();
                    _output.WriteLine($"Topics in DB: {tCount}");
                    
                    cmd.CommandText = "SELECT name FROM transport_topic";
                    using (var reader = cmd.ExecuteReader())
                    {
                        while(reader.Read()) _output.WriteLine($"Topic: {reader.GetString(0)}");
                    }
                    
                    cmd.CommandText = "SELECT name FROM transport_queue";
                    using (var reader = cmd.ExecuteReader())
                    {
                        while(reader.Read()) _output.WriteLine($"Queue: {reader.GetString(0)}");
                    }
                }
                catch(Exception ex)
                {
                     _output.WriteLine($"Failed to inspect DB: {ex.Message}");
                }
            }
        }

    }

    public class PingConsumer : IConsumer<PingMessage>
    {
        public static readonly TaskCompletionSource<PingMessage> Completed = new();

        public Task Consume(ConsumeContext<PingMessage> context)
        {
            Completed.TrySetResult(context.Message);
            return Task.CompletedTask;
        }
    }
}
