namespace MassTransit.SqlTransport.Sqlite
{
    using System;
    using System.Collections.Generic;
    using System.Data;
    using System.Linq;
    using System.Text.Json;
    using System.Threading;
    using System.Threading.Tasks;
    using Dapper;
    using Microsoft.Data.Sqlite;
    using Serialization;
    using Topology;


    /// <summary>
    /// System.Data.Sqlite 기반 전송 계층에서 큐와 메시지를 다루는 클라이언트 컨텍스트입니다.
    /// Message와 MessageDelivery 테이블을 분리하여 SQL Server 구조와 동일하게 동작합니다.
    /// </summary>
    public class SqliteClientContext :
        SqlClientContext
    {
        readonly Guid _consumerId;
        readonly SqliteDbConnectionContext _context;

        public SqliteClientContext(SqliteDbConnectionContext context, CancellationToken cancellationToken)
            : base(context, cancellationToken)
        {
            _context = context;
            _consumerId = NewId.NextGuid();
        }

        /// <summary>
        /// 큐를 생성하고 식별자를 반환합니다. 이미 존재하면 기존 큐 ID를 조회합니다.
        /// SQL Server와 동일하게 Normal, Error, DeadLetter 3개의 큐를 생성합니다.
        /// </summary>
        public override async Task<long> CreateQueue(Queue queue)
        {
            var now = DateTime.UtcNow;

            // SQL Server처럼 3개 타입의 큐를 모두 생성 (Normal=1, Error=2, DeadLetter=3)
            await ExecuteNonQuery($@"
                INSERT OR IGNORE INTO {_context.Schema}_queue (name, type, auto_delete_on_idle_seconds, max_delivery_count, created, updated)
                VALUES (@queueName, 1, @autoDelete, @maxDeliveryCount, @now, @now);
                INSERT OR IGNORE INTO {_context.Schema}_queue (name, type, auto_delete_on_idle_seconds, max_delivery_count, created, updated)
                VALUES (@queueName, 2, @autoDelete, @maxDeliveryCount, @now, @now);
                INSERT OR IGNORE INTO {_context.Schema}_queue (name, type, auto_delete_on_idle_seconds, max_delivery_count, created, updated)
                VALUES (@queueName, 3, @autoDelete, @maxDeliveryCount, @now, @now);
            ", new
            {
                queueName = queue.QueueName,
                autoDelete = (int?)queue.AutoDeleteOnIdle?.TotalSeconds,
                maxDeliveryCount = queue.MaxDeliveryCount ?? 10,
                now
            });

            var result = await Execute<long>($"SELECT id FROM {_context.Schema}_queue WHERE name = @queueName AND type = 1;", new
            {
                queueName = queue.QueueName
            });

            return result ?? throw new SqlTopologyException("Create queue failed");
        }

        /// <summary>
        /// 토픽을 생성하고 식별자를 반환합니다.
        /// </summary>
        public override async Task<long> CreateTopic(Topic topic)
        {
            var now = DateTime.UtcNow;

            await ExecuteNonQuery($@"
                INSERT OR IGNORE INTO {_context.Schema}_topic (name, created, updated)
                VALUES (@topicName, @now, @now);
            ", new
            {
                topicName = topic.TopicName,
                now
            });

            var result = await Execute<long>($"SELECT id FROM {_context.Schema}_topic WHERE name = @topicName;", new
            {
                topicName = topic.TopicName
            });

            return result ?? throw new SqlTopologyException("Create topic failed");
        }

        /// <summary>
        /// 토픽 간 구독을 생성하고 구독 식별자를 반환합니다.
        /// </summary>
        public override async Task<long> CreateTopicSubscription(TopicToTopicSubscription subscription)
        {
            var now = DateTime.UtcNow;

            await ExecuteNonQuery($@"
                INSERT OR IGNORE INTO {_context.Schema}_topic_subscription 
                    (source_topic_id, destination_topic_id, subscription_type, routing_key, filter, created, updated)
                SELECT 
                    st.id,
                    dt.id,
                    @subscriptionType,
                    @routingKey,
                    @filter,
                    @now,
                    @now
                FROM {_context.Schema}_topic st, {_context.Schema}_topic dt
                WHERE st.name = @sourceTopicName AND dt.name = @destTopicName;
            ", new
            {
                sourceTopicName = subscription.Source.TopicName,
                destTopicName = subscription.Destination.TopicName,
                subscriptionType = (int)subscription.SubscriptionType,
                routingKey = subscription.RoutingKey ?? "",
                filter = "{}",
                now
            });

            var result = await Execute<long>($@"
                SELECT id FROM {_context.Schema}_topic_subscription 
                WHERE source_topic_id = (SELECT id FROM {_context.Schema}_topic WHERE name = @sourceTopicName)
                  AND destination_topic_id = (SELECT id FROM {_context.Schema}_topic WHERE name = @destTopicName);
            ", new
            {
                sourceTopicName = subscription.Source.TopicName,
                destTopicName = subscription.Destination.TopicName
            });

            return result ?? throw new SqlTopologyException("Create topic subscription failed");
        }

        /// <summary>
        /// 토픽에서 큐로의 구독을 생성하고 구독 식별자를 반환합니다.
        /// </summary>
        public override async Task<long> CreateQueueSubscription(TopicToQueueSubscription subscription)
        {
            var now = DateTime.UtcNow;

            await ExecuteNonQuery($@"
                INSERT OR IGNORE INTO {_context.Schema}_queue_subscription 
                    (source_topic_id, destination_queue_id, subscription_type, routing_key, filter, created, updated)
                SELECT 
                    t.id,
                    q.id,
                    @subscriptionType,
                    @routingKey,
                    @filter,
                    @now,
                    @now
                FROM {_context.Schema}_topic t, {_context.Schema}_queue q
                WHERE t.name = @sourceTopicName AND q.name = @destQueueName AND q.type = 1;
            ", new
            {
                sourceTopicName = subscription.Source.TopicName,
                destQueueName = subscription.Destination.QueueName,
                subscriptionType = (int)subscription.SubscriptionType,
                routingKey = subscription.RoutingKey ?? "",
                filter = "{}",
                now
            });

            var result = await Execute<long>($@"
                SELECT id FROM {_context.Schema}_queue_subscription 
                WHERE source_topic_id = (SELECT id FROM {_context.Schema}_topic WHERE name = @sourceTopicName)
                  AND destination_queue_id = (SELECT id FROM {_context.Schema}_queue WHERE name = @destQueueName AND type = 1);
            ", new
            {
                sourceTopicName = subscription.Source.TopicName,
                destQueueName = subscription.Destination.QueueName
            });

            return result ?? throw new SqlTopologyException("Create queue subscription failed");
        }

        /// <summary>
        /// 지정 큐의 메시지를 모두 삭제하고 삭제된 개수를 반환합니다.
        /// </summary>
        public override async Task<long> PurgeQueue(string queueName, CancellationToken cancellationToken)
        {
            // MessageDelivery 삭제 (CASCADE로 고아 Message도 정리됨)
            var sql = $@"
                DELETE FROM {_context.Schema}_message_delivery 
                WHERE queue_id = (SELECT id FROM {_context.Schema}_queue WHERE name = @queueName AND type = 1);
                SELECT changes();
            ";

            var deleted = await Execute<long>(sql, new { queueName });

            return deleted ?? 0;
        }

        /// <summary>
        /// 최대 재전송 횟수를 초과한 메시지를 삭제하고 삭제 수를 반환합니다.
        /// </summary>
        public override async Task<int?> DeadLetterQueue(string queueName, int messageCount)
        {
            // SQLite는 DELETE...LIMIT를 지원하지 않으므로 rowid 서브쿼리 사용
            var sql = $@"
                DELETE FROM {_context.Schema}_message_delivery
                WHERE rowid IN (
                    SELECT rowid FROM {_context.Schema}_message_delivery
                    WHERE queue_id = (SELECT id FROM {_context.Schema}_queue WHERE name = @queueName AND type = 1)
                      AND delivery_count >= max_delivery_count
                    ORDER BY priority, enqueue_time, message_delivery_id
                    LIMIT @messageCount
                );
                SELECT changes();
            ";

            var deleted = await Execute<long>(sql, new { queueName, messageCount });

            return (int?)(deleted ?? 0);
        }

        /// <summary>
        /// 큐에서 메시지를 잠금하고 가져옵니다.
        /// </summary>
        public override async Task<IEnumerable<SqlTransportMessage>> ReceiveMessages(string queueName, SqlReceiveMode mode, int messageLimit,
            int concurrentLimit, TimeSpan lockDuration)
        {
            var now = DateTime.UtcNow;

            // 만료된 잠금 해제
            if (lockDuration > TimeSpan.Zero)
            {
                var expiredBefore = now - lockDuration;
                await ExecuteNonQuery($@"
                    UPDATE {_context.Schema}_message_delivery
                    SET consumer_id = NULL,
                        lock_id = NULL
                    WHERE queue_id = (SELECT id FROM {_context.Schema}_queue WHERE name = @queueName AND type = 1)
                      AND consumer_id IS NOT NULL
                      AND last_delivered IS NOT NULL
                      AND last_delivered <= @expiredBefore;
                ", new { queueName, expiredBefore });
            }

            var fetchCount = Math.Max(0, messageLimit);

            if (fetchCount == 0)
                return Array.Empty<SqlTransportMessage>();

            // 동시 처리 제한
            if (concurrentLimit > 0)
            {
                var inFlight = await Execute<int>($@"
                    SELECT COUNT(1) FROM {_context.Schema}_message_delivery 
                    WHERE queue_id = (SELECT id FROM {_context.Schema}_queue WHERE name = @queueName AND type = 1) 
                    AND consumer_id = @consumerId;
                ", new { queueName, consumerId = _consumerId }) ?? 0;

                fetchCount = Math.Min(fetchCount, Math.Max(0, concurrentLimit - inFlight));

                if (fetchCount == 0)
                    return Array.Empty<SqlTransportMessage>();
            }

            var lockId = NewId.NextGuid();

            // SQLite에서 UPDATE와 SELECT를 분리 실행해야 결과가 제대로 반환됨
            var updateSql = $@"
                UPDATE {_context.Schema}_message_delivery
                SET consumer_id = @consumerId,
                    lock_id = @lockId,
                    last_delivered = @now,
                    delivery_count = delivery_count + 1
                WHERE message_delivery_id IN (
                    SELECT message_delivery_id
                    FROM {_context.Schema}_message_delivery
                    WHERE queue_id = (SELECT id FROM {_context.Schema}_queue WHERE name = @queueName AND type = 1)
                      AND consumer_id IS NULL
                      AND (expiration_time IS NULL OR expiration_time > @now)
                    ORDER BY priority, enqueue_time, message_delivery_id
                    LIMIT @fetchCount
                );
            ";

            await ExecuteNonQuery(updateSql, new
            {
                queueName,
                consumerId = _consumerId,
                lockId,
                now,
                fetchCount
            });

            // Dapper의 MatchNamesWithUnderscores가 snake_case를 PascalCase로 자동 매핑함
            // SqlTransportMessage 클래스에 맞게 컬럼 선택
            var selectSql = $@"
                SELECT 
                    md.message_delivery_id,
                    m.transport_message_id,
                    q.name AS queue_name,
                    md.priority,
                    md.enqueue_time,
                    md.expiration_time,
                    md.partition_key,
                    md.routing_key,
                    md.consumer_id,
                    md.lock_id,
                    md.delivery_count,
                    md.transport_headers,
                    m.content_type,
                    m.message_type,
                    m.body,
                    m.binary_body,
                    m.message_id,
                    m.correlation_id,
                    m.conversation_id,
                    m.request_id,
                    m.initiator_id,
                    m.source_address,
                    m.destination_address,
                    m.response_address,
                    m.fault_address,
                    m.sent_time,
                    m.headers,
                    m.host
                FROM {_context.Schema}_message_delivery md
                INNER JOIN {_context.Schema}_message m ON md.transport_message_id = m.transport_message_id
                INNER JOIN {_context.Schema}_queue q ON md.queue_id = q.id
                WHERE md.lock_id = @lockId;
            ";

            return await Query<SqlTransportMessage>(selectSql, new { lockId }, CancellationToken);
        }

        /// <summary>
        /// 큐의 마지막 갱신 시간을 현재 시각으로 갱신합니다.
        /// </summary>
        public override Task TouchQueue(string queueName)
        {
            var sql = $@"
                UPDATE {_context.Schema}_queue 
                SET updated = @now 
                WHERE name = @queueName;
            ";

            return ExecuteNonQuery(sql, new { queueName, now = DateTime.UtcNow });
        }

        /// <summary>
        /// 지정 큐로 메시지를 전송합니다. Message 테이블에 본문을, MessageDelivery 테이블에 배달 정보를 저장합니다.
        /// </summary>
        public override Task Send<T>(string queueName, SqlMessageSendContext<T> context)
        {
            IEnumerable<KeyValuePair<string, object>> headers = context.Headers.GetAll().ToList();
            var headersAsJson = headers.Any() ? JsonSerializer.Serialize(headers, SystemTextJsonMessageSerializer.Options) : null;

            Guid? schedulingTokenId = context.Headers.Get<Guid>(MessageHeaders.SchedulingTokenId);
            DateTime? expirationTime = context.TimeToLive.HasValue ? DateTime.UtcNow + context.TimeToLive.Value : null;
            DateTime enqueueTime = context.Delay.HasValue ? DateTime.UtcNow + context.Delay.Value : DateTime.UtcNow;

            // Message 테이블에 본문 저장
            var sql = $@"
                INSERT OR IGNORE INTO {_context.Schema}_message (
                    transport_message_id, content_type, message_type, body, binary_body,
                    message_id, correlation_id, conversation_id, request_id, initiator_id,
                    source_address, destination_address, response_address, fault_address,
                    sent_time, headers, host, scheduling_token_id
                ) VALUES (
                    @transportMessageId, @contentType, @messageType, @body, NULL,
                    @messageId, @correlationId, @conversationId, @requestId, @initiatorId,
                    @sourceAddress, @destinationAddress, @responseAddress, @faultAddress,
                    @sentTime, @headers, @host, @schedulingTokenId
                );
                
                INSERT INTO {_context.Schema}_message_delivery (
                    transport_message_id, queue_id, priority, enqueue_time, expiration_time,
                    partition_key, routing_key, delivery_count, max_delivery_count, transport_headers
                )
                SELECT 
                    @transportMessageId, q.id, @priority, @enqueueTime, @expirationTime,
                    @partitionKey, @routingKey, 0, q.max_delivery_count, '{{}}'
                FROM {_context.Schema}_queue q
                WHERE q.name = @entityName AND q.type = 1;
            ";

            if (schedulingTokenId.HasValue && context.Delay.HasValue)
            {
                sql += $@"
                    INSERT INTO {_context.Schema}_scheduled_message (
                        token_id, queue_id, transport_message_id, delivery_time
                    ) VALUES (
                        @schedulingTokenId,
                        (SELECT id FROM {_context.Schema}_queue WHERE name = @entityName AND type = 1),
                        @transportMessageId, @enqueueTime
                    );
                ";
            }

            return ExecuteNonQuery(sql, new
            {
                entityName = queueName,
                priority = (int)(context.Priority ?? 100),
                transportMessageId = context.TransportMessageId,
                body = context.Body.GetString(),
                contentType = context.ContentType?.MediaType,
                messageType = string.Join(";", context.SupportedMessageTypes),
                messageId = context.MessageId,
                correlationId = context.CorrelationId,
                conversationId = context.ConversationId,
                requestId = context.RequestId,
                initiatorId = context.InitiatorId,
                sourceAddress = context.SourceAddress?.ToString(),
                destinationAddress = context.DestinationAddress?.ToString(),
                responseAddress = context.ResponseAddress?.ToString(),
                faultAddress = context.FaultAddress?.ToString(),
                sentTime = context.SentTime,
                expirationTime,
                headers = headersAsJson,
                host = HostInfoCache.HostInfoJson,
                partitionKey = context.PartitionKey,
                routingKey = context.RoutingKey,
                enqueueTime,
                schedulingTokenId
            });
        }

        /// <summary>
        /// 토픽에 게시된 메시지를 구독 큐들로 복제합니다.
        /// </summary>
        public override Task Publish<T>(string topicName, SqlMessageSendContext<T> context)
        {
            IEnumerable<KeyValuePair<string, object>> headers = context.Headers.GetAll().ToList();
            var headersAsJson = headers.Any() ? JsonSerializer.Serialize(headers, SystemTextJsonMessageSerializer.Options) : null;

            DateTime? expirationTime = context.TimeToLive.HasValue ? DateTime.UtcNow + context.TimeToLive.Value : null;
            DateTime enqueueTime = context.Delay.HasValue ? DateTime.UtcNow + context.Delay.Value : DateTime.UtcNow;

            // Message 테이블에 본문 저장 후, 모든 구독 큐에 MessageDelivery 생성
            var sql = $@"
                INSERT OR IGNORE INTO {_context.Schema}_message (
                    transport_message_id, content_type, message_type, body, binary_body,
                    message_id, correlation_id, conversation_id, request_id, initiator_id,
                    source_address, destination_address, response_address, fault_address,
                    sent_time, headers, host, scheduling_token_id
                ) VALUES (
                    @transportMessageId, @contentType, @messageType, @body, NULL,
                    @messageId, @correlationId, @conversationId, @requestId, @initiatorId,
                    @sourceAddress, @destinationAddress, @responseAddress, @faultAddress,
                    @sentTime, @headers, @host, NULL
                );
                
                INSERT INTO {_context.Schema}_message_delivery (
                    transport_message_id, queue_id, priority, enqueue_time, expiration_time,
                    partition_key, routing_key, delivery_count, max_delivery_count, transport_headers
                )
                SELECT 
                    @transportMessageId, qs.destination_queue_id, @priority, @enqueueTime, @expirationTime,
                    @partitionKey, @routingKey, 0, q.max_delivery_count, '{{}}'
                FROM {_context.Schema}_queue_subscription qs
                INNER JOIN {_context.Schema}_topic t ON qs.source_topic_id = t.id
                INNER JOIN {_context.Schema}_queue q ON q.id = qs.destination_queue_id
                WHERE t.name = @entityName;
            ";

            return ExecuteNonQuery(sql, new
            {
                entityName = topicName,
                priority = (int)(context.Priority ?? 100),
                transportMessageId = context.TransportMessageId,
                body = context.Body.GetString(),
                contentType = context.ContentType?.MediaType,
                messageType = string.Join(";", context.SupportedMessageTypes),
                messageId = context.MessageId,
                correlationId = context.CorrelationId,
                conversationId = context.ConversationId,
                requestId = context.RequestId,
                initiatorId = context.InitiatorId,
                sourceAddress = context.SourceAddress?.ToString(),
                destinationAddress = context.DestinationAddress?.ToString(),
                responseAddress = context.ResponseAddress?.ToString(),
                faultAddress = context.FaultAddress?.ToString(),
                sentTime = context.SentTime,
                expirationTime,
                headers = headersAsJson,
                host = HostInfoCache.HostInfoJson,
                partitionKey = context.PartitionKey,
                routingKey = context.RoutingKey,
                enqueueTime
            });
        }

        /// <summary>
        /// 잠금이 부여된 메시지를 삭제하고 성공 여부를 반환합니다.
        /// </summary>
        public override async Task<bool> DeleteMessage(Guid lockId, long messageDeliveryId)
        {
            var sql = $@"
                DELETE FROM {_context.Schema}_message_delivery 
                WHERE message_delivery_id = @messageDeliveryId AND lock_id = @lockId;
                SELECT changes();
            ";

            var result = await Execute<long>(sql, new { messageDeliveryId, lockId });

            return (result ?? 0) > 0;
        }

        /// <summary>
        /// 예약 메시지 및 본문 메시지를 함께 삭제합니다.
        /// </summary>
        public override async Task<bool> DeleteScheduledMessage(Guid tokenId, CancellationToken cancellationToken)
        {
            // scheduled_message를 먼저 삭제한 뒤 고아 message 정리
            var sql = $@"
                DELETE FROM {_context.Schema}_scheduled_message
                WHERE token_id = @tokenId;
                DELETE FROM {_context.Schema}_message
                WHERE transport_message_id NOT IN (
                    SELECT transport_message_id FROM {_context.Schema}_message_delivery
                )
                AND transport_message_id NOT IN (
                    SELECT transport_message_id FROM {_context.Schema}_scheduled_message
                );
                SELECT changes();
            ";

            var result = await Execute<long>(sql, new { tokenId });

            return (result ?? 0) > 0;
        }

        /// <summary>
        /// 메시지를 다른 큐로 이동시키며 헤더를 갱신합니다.
        /// </summary>
        public override async Task<bool> MoveMessage(Guid lockId, long messageDeliveryId, string queueName, SqlQueueType queueType, SendHeaders sendHeaders)
        {
            IEnumerable<KeyValuePair<string, object>> headers = sendHeaders.GetAll().ToList();
            var headersAsJson = headers.Any() ? JsonSerializer.Serialize(headers, SystemTextJsonMessageSerializer.Options) : null;

            var sql = $@"
                UPDATE {_context.Schema}_message_delivery
                SET queue_id = (SELECT id FROM {_context.Schema}_queue WHERE name = @queueName AND type = @queueType),
                    transport_headers = COALESCE(@headers, transport_headers),
                    consumer_id = NULL,
                    lock_id = NULL,
                    delivery_count = 0
                WHERE message_delivery_id = @messageDeliveryId AND lock_id = @lockId;
                SELECT changes();
            ";

            var result = await ExecuteScalar(sql, new
            {
                messageDeliveryId,
                lockId,
                queueName,
                queueType = (int)queueType,
                headers = headersAsJson
            }, 0L);

            return result > 0;
        }

        /// <summary>
        /// 메시지 잠금의 만료 시각을 연장합니다.
        /// </summary>
        public override async Task<bool> RenewLock(Guid lockId, long messageDeliveryId, TimeSpan duration)
        {
            var sql = $@"
                UPDATE {_context.Schema}_message_delivery
                SET last_delivered = @now
                WHERE message_delivery_id = @messageDeliveryId AND lock_id = @lockId;
                SELECT changes();
            ";

            var result = await ExecuteScalar(sql, new
            {
                messageDeliveryId,
                lockId,
                now = DateTime.UtcNow
            }, 0L);

            return result > 0;
        }

        /// <summary>
        /// 메시지 잠금을 해제하고 필요 시 재배치까지 수행합니다.
        /// </summary>
        public override async Task<bool> Unlock(Guid lockId, long messageDeliveryId, TimeSpan delay, SendHeaders sendHeaders)
        {
            IEnumerable<KeyValuePair<string, object>> headers = sendHeaders.GetAll().ToList();
            var headersAsJson = headers.Any() ? JsonSerializer.Serialize(headers, SystemTextJsonMessageSerializer.Options) : null;

            var sql = $@"
                UPDATE {_context.Schema}_message_delivery
                SET consumer_id = NULL,
                    lock_id = NULL,
                    enqueue_time = @enqueueTime,
                    transport_headers = COALESCE(@headers, transport_headers)
                WHERE message_delivery_id = @messageDeliveryId AND lock_id = @lockId;
                SELECT changes();
            ";

            var result = await ExecuteScalar(sql, new
            {
                messageDeliveryId,
                lockId,
                enqueueTime = delay > TimeSpan.Zero ? DateTime.UtcNow + delay : DateTime.UtcNow,
                headers = headersAsJson
            }, 0L);

            return result > 0;
        }

        /// <summary>
        /// SQL을 실행하고 첫 행을 구조체로 반환합니다.
        /// </summary>
        protected async Task<T?> Execute<T>(string sql, object? parameters = null)
            where T : struct
        {
            return await _context.Query(async (connection, transaction) =>
            {
                return await connection.QueryFirstOrDefaultAsync<T>(sql, parameters, transaction);
            }, CancellationToken);
        }

        /// <summary>
        /// SQL을 실행하고 결과가 없으면 기본값을 반환하는 스칼라 도우미입니다.
        /// </summary>
        protected async Task<T> ExecuteScalar<T>(string sql, object? parameters, T defaultValue)
            where T : struct
        {
            var result = await Execute<T>(sql, parameters);
            return result ?? defaultValue;
        }

        /// <summary>
        /// SQL을 실행하고 결과 시퀀스를 반환합니다.
        /// </summary>
        protected async Task<IEnumerable<T>> Query<T>(string sql, object? parameters, CancellationToken cancellationToken)
        {
            return await _context.Query(async (connection, transaction) =>
            {
                return await connection.QueryAsync<T>(sql, parameters, transaction);
            }, cancellationToken);
        }

        /// <summary>
        /// 결과를 반환하지 않는 SQL을 실행합니다.
        /// </summary>
        protected async Task ExecuteNonQuery(string sql, object? parameters = null)
        {
            await _context.Query(async (connection, transaction) =>
            {
                try
                {
                    await connection.ExecuteAsync(sql, parameters, transaction);
                }
                catch (SqliteException ex) when (ex.SqliteErrorCode == 19)
                {
                    throw new SqlTopologyException("A database constraint was violated during SQL execution", ex);
                }
                catch (SqlTopologyException)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    throw new SqlTopologyException("An error occurred during SQL execution", ex);
                }

                return 0;
            }, CancellationToken);
        }
    }
}