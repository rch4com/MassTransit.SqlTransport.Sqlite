using MassTransit.Comprehensive.Contracts;
using Microsoft.Extensions.Logging;

namespace MassTransit.Comprehensive.Publisher;

/// <summary>
/// Hangfire에서 1분마다 실행되는 메시지 발행 작업
/// </summary>
public class MessagePublisherJob
{
    private readonly IPublishEndpoint _publishEndpoint;
    private readonly ILogger<MessagePublisherJob> _logger;

    public MessagePublisherJob(IPublishEndpoint publishEndpoint, ILogger<MessagePublisherJob> logger)
    {
        _publishEndpoint = publishEndpoint;
        _logger = logger;
    }

    /// <summary>
    /// IPC 채널로 메시지를 발행합니다
    /// </summary>
    public async Task PublishToIpcChannel()
    {
        var message = new ScheduledContractMessage
        {
            MessageId = Guid.NewGuid(),
            Timestamp = DateTime.Now,
            Channel = "IPC",
            Content = $"[IPC] 정기 스케줄 메시지 - {DateTime.Now:yyyy-MM-dd HH:mm:ss}"
        };

        await _publishEndpoint.Publish(message);
        
        _logger.LogInformation(
            "📤 [IPC] 메시지 발행 - ID: {MessageId}, 시간: {Timestamp}",
            message.MessageId,
            message.Timestamp);
    }

    /// <summary>
    /// Network 채널로 메시지를 발행합니다
    /// </summary>
    public async Task PublishToNetworkChannel()
    {
        var message = new ScheduledContractMessage
        {
            MessageId = Guid.NewGuid(),
            Timestamp = DateTime.Now,
            Channel = "Network",
            Content = $"[Network] 정기 스케줄 메시지 - {DateTime.Now:yyyy-MM-dd HH:mm:ss}"
        };

        await _publishEndpoint.Publish(message);
        
        _logger.LogInformation(
            "📤 [Network] 메시지 발행 - ID: {MessageId}, 시간: {Timestamp}",
            message.MessageId,
            message.Timestamp);
    }
}
