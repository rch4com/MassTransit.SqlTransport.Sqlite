namespace MassTransit.Comprehensive.Contracts;

/// <summary>
/// 스케줄러가 1분마다 발행하는 메시지
/// </summary>
public record ScheduledContractMessage
{
    /// <summary>
    /// 메시지 ID
    /// </summary>
    public Guid MessageId { get; init; }

    /// <summary>
    /// 메시지 생성 시간
    /// </summary>
    public DateTime Timestamp { get; init; }

    /// <summary>
    /// 메시지 내용
    /// </summary>
    public string Content { get; init; } = string.Empty;

    /// <summary>
    /// 메시지가 발행된 채널 (IPC 또는 Network)
    /// </summary>
    public string Channel { get; init; } = string.Empty;
}
