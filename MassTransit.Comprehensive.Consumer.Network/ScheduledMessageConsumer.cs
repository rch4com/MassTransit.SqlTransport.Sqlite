using MassTransit.Comprehensive.Contracts;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Logging;

namespace MassTransit.Comprehensive.Consumer.Network;

/// <summary>
/// ScheduledMessage를 소비하고 로그 DB에 저장하는 Network Consumer
/// </summary>
public class ScheduledMessageConsumer : IConsumer<ScheduledContractMessage>
{
    private readonly ILogger<ScheduledMessageConsumer> _logger;

    public ScheduledMessageConsumer(ILogger<ScheduledMessageConsumer> logger)
    {
        _logger = logger;
    }

    public async Task Consume(ConsumeContext<ScheduledContractMessage> context)
    {
        var message = context.Message;
        
        _logger.LogInformation(
            "📩 [Network Consumer] 메시지 수신 - ID: {MessageId}, 채널: {Channel}, 시간: {Timestamp}, 내용: {Content}",
            message.MessageId,
            message.Channel,
            message.Timestamp,
            message.Content);

        // 로그 DB에 저장
        await SaveToLogsDatabase(message);
        
        _logger.LogInformation("💾 [Network Consumer] 로그 DB에 저장 완료");
    }

    /// <summary>
    /// 메시지를 로그 데이터베이스에 저장합니다
    /// </summary>
    private async Task SaveToLogsDatabase(ScheduledContractMessage message)
    {
        var connectionString = DatabaseSetup.GetLogsConnectionString();
        
        await using var connection = new SqliteConnection(connectionString);
        await connection.OpenAsync();

        await using var command = connection.CreateCommand();
        command.CommandText = @"
            INSERT INTO MessageLogs (MessageId, Timestamp, Channel, Content, ReceivedAt)
            VALUES (@MessageId, @Timestamp, @Channel, @Content, @ReceivedAt)
        ";
        
        command.Parameters.AddWithValue("@MessageId", message.MessageId.ToString());
        command.Parameters.AddWithValue("@Timestamp", message.Timestamp.ToString("o"));
        command.Parameters.AddWithValue("@Channel", message.Channel);
        command.Parameters.AddWithValue("@Content", message.Content);
        command.Parameters.AddWithValue("@ReceivedAt", DateTime.Now.ToString("o"));

        await command.ExecuteNonQueryAsync();
    }
}
