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

        public override async Task<long> CreateQueue(Queue queue)
        {
            var sql = $@"
                INSERT OR IGNORE INTO {_context.Schema}_queue (name, auto_delete_on_idle_seconds, max_delivery_count, created, updated)
                VALUES (@queueName, @autoDelete, @maxDeliveryCount, @now, @now);
                
                SELECT id FROM {_context.Schema}_queue WHERE name = @queueName;
            ";

            var result = await Execute<long>(sql, new
            {
                queueName = queue.QueueName,
                autoDelete = (int?)queue.AutoDeleteOnIdle?.TotalSeconds,
                maxDeliveryCount = queue.MaxDeliveryCount,
                now = DateTime.UtcNow
            });

            return result ?? throw new SqlTopologyException("Create queue failed");
        }

        public override async Task<long> CreateTopic(Topic topic)
        {
            var sql = $@"
                INSERT OR IGNORE INTO {_context.Schema}_topic (name, created, updated)
                VALUES (@topicName, @now, @now);
                
                SELECT id FROM {_context.Schema}_topic WHERE name = @topicName;
            ";

            var result = await Execute<long>(sql, new 
            { 
                topicName = topic.TopicName,
                now = DateTime.UtcNow
            });

            return result ?? throw new SqlTopologyException("Create topic failed");
        }

        public override async Task<long> CreateTopicSubscription(TopicToTopicSubscription subscription)
        {
            var sql = $@"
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
                
                SELECT id FROM {_context.Schema}_topic_subscription 
                WHERE source_topic_id = (SELECT id FROM {_context.Schema}_topic WHERE name = @sourceTopicName)
                  AND destination_topic_id = (SELECT id FROM {_context.Schema}_topic WHERE name = @destTopicName);
            ";

            var result = await Execute<long>(sql, new
            {
                sourceTopicName = subscription.Source.TopicName,
                destTopicName = subscription.Destination.TopicName,
                subscriptionType = (int)subscription.SubscriptionType,
                routingKey = subscription.RoutingKey ?? "",
                filter = "{}",
                now = DateTime.UtcNow
            });

            return result ?? throw new SqlTopologyException("Create topic subscription failed");
        }

        public override async Task<long> CreateQueueSubscription(TopicToQueueSubscription subscription)
        {
            var sql = $@"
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
                WHERE t.name = @sourceTopicName AND q.name = @destQueueName;
                
                SELECT id FROM {_context.Schema}_queue_subscription 
                WHERE source_topic_id = (SELECT id FROM {_context.Schema}_topic WHERE name = @sourceTopicName)
                  AND destination_queue_id = (SELECT id FROM {_context.Schema}_queue WHERE name = @destQueueName);
            ";

            var result = await Execute<long>(sql, new
            {
                sourceTopicName = subscription.Source.TopicName,
                destQueueName = subscription.Destination.QueueName,
                subscriptionType = (int)subscription.SubscriptionType,
                routingKey = subscription.RoutingKey ?? "",
                filter = "{}",
                now = DateTime.UtcNow
            });

            return result ?? throw new SqlTopologyException("Create queue subscription failed");
        }

        public override async Task<long> PurgeQueue(string queueName, CancellationToken cancellationToken)
        {
            var sql = $@"
                DELETE FROM {_context.Schema}_message 
                WHERE queue_id = (SELECT id FROM {_context.Schema}_queue WHERE name = @queueName);
                
                SELECT CHANGES();
            ";

            return await ExecuteScalar(sql, new { queueName }, 0L);
        }

        public override async Task<IEnumerable<SqlTransportMessage>> ReceiveMessages(string queueName, SqlReceiveMode mode, int messageLimit,
            int concurrentLimit, TimeSpan lockDuration)
        {
            var sql = $@"
                UPDATE {_context.Schema}_message
                SET consumer_id = @consumerId,
                    lock_id = @lockId,
                    last_delivered = @now,
                    delivery_count = delivery_count + 1
                WHERE transport_message_id IN (
                    SELECT transport_message_id 
                    FROM {_context.Schema}_message
                    WHERE queue_id = (SELECT id FROM {_context.Schema}_queue WHERE name = @queueName)
                      AND consumer_id IS NULL
                      AND (expiration_time IS NULL OR expiration_time > @now)
                    ORDER BY priority, enqueue_time
                    LIMIT @fetchCount
                );
                
                SELECT * FROM {_context.Schema}_message
                WHERE lock_id = @lockId;
            ";

            return await Query<SqlTransportMessage>(sql, new
            {
                queueName,
                consumerId = _consumerId,
                lockId = NewId.NextGuid(),
                now = DateTime.UtcNow,
                fetchCount = messageLimit
            }, CancellationToken);
        }

        public override Task TouchQueue(string queueName)
        {
            var sql = $@"
                UPDATE {_context.Schema}_queue 
                SET updated = @now 
                WHERE name = @queueName;
            ";

            return ExecuteNonQuery(sql, new { queueName, now = DateTime.UtcNow });
        }

        public override async Task<int?> DeadLetterQueue(string queueName, int messageCount)
        {
            // SQLite는 DELETE...LIMIT를 지원하지 않으므로 rowid 서브쿼리 사용
            var sql = $@"
                DELETE FROM {_context.Schema}_message
                WHERE rowid IN (
                    SELECT rowid FROM {_context.Schema}_message
                    WHERE queue_id = (SELECT id FROM {_context.Schema}_queue WHERE name = @queueName)
                      AND delivery_count >= max_delivery_count
                    LIMIT @messageCount
                );
                
                SELECT changes();
            ";

            return await Execute<int>(sql, new { queueName, messageCount });
        }

        public override Task Send<T>(string queueName, SqlMessageSendContext<T> context)
        {
            IEnumerable<KeyValuePair<string, object>> headers = context.Headers.GetAll().ToList();
            var headersAsJson = headers.Any() ? JsonSerializer.Serialize(headers, SystemTextJsonMessageSerializer.Options) : null;

            Guid? schedulingTokenId = context.Headers.Get<Guid>(MessageHeaders.SchedulingTokenId);
            DateTime? expirationTime = context.TimeToLive.HasValue ? DateTime.UtcNow + context.TimeToLive.Value : null;
            DateTime enqueueTime = context.Delay.HasValue ? DateTime.UtcNow + context.Delay.Value : DateTime.UtcNow;

            var sql = $@"
                INSERT INTO {_context.Schema}_message (
                    transport_message_id, queue_id, priority, enqueue_time, expiration_time,
                    delivery_count, max_delivery_count, transport_headers, content_type, message_type,
                    body, message_id, correlation_id, conversation_id, request_id, initiator_id,
                    source_address, destination_address, response_address, fault_address,
                    sent_time, headers, host, partition_key, routing_key
                ) VALUES (
                    @transportMessageId,
                    (SELECT id FROM {_context.Schema}_queue WHERE name = @entityName),
                    @priority, @enqueueTime, @expirationTime,
                    0, @maxDeliveryCount, '{{}}', @contentType, @messageType,
                    @body, @messageId, @correlationId, @conversationId, @requestId, @initiatorId,
                    @sourceAddress, @destinationAddress, @responseAddress, @faultAddress,
                    @sentTime, @headers, @host, @partitionKey, @routingKey
                );
            ";

            if (schedulingTokenId.HasValue && context.Delay.HasValue)
            {
                sql += $@"
                    INSERT INTO {_context.Schema}_scheduled_message (
                        token_id, queue_id, transport_message_id, delivery_time
                    ) VALUES (
                        @schedulingTokenId,
                        (SELECT id FROM {_context.Schema}_queue WHERE name = @entityName),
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
                schedulingTokenId,
                maxDeliveryCount = 10
            });
        }

        public override Task Publish<T>(string topicName, SqlMessageSendContext<T> context)
        {
            // For publish, we need to send to all subscribed queues
            // This is a simplified implementation - full implementation would query subscriptions
            IEnumerable<KeyValuePair<string, object>> headers = context.Headers.GetAll().ToList();
            var headersAsJson = headers.Any() ? JsonSerializer.Serialize(headers, SystemTextJsonMessageSerializer.Options) : null;

            DateTime? expirationTime = context.TimeToLive.HasValue ? DateTime.UtcNow + context.TimeToLive.Value : null;
            DateTime enqueueTime = context.Delay.HasValue ? DateTime.UtcNow + context.Delay.Value : DateTime.UtcNow;

            var sql = $@"
                INSERT INTO {_context.Schema}_message (
                    transport_message_id, queue_id, priority, enqueue_time, expiration_time,
                    delivery_count, max_delivery_count, transport_headers, content_type, message_type,
                    body, message_id, correlation_id, conversation_id, request_id, initiator_id,
                    source_address, destination_address, response_address, fault_address,
                    sent_time, headers, host, partition_key, routing_key
                )
                SELECT 
                    @transportMessageId, qs.destination_queue_id, @priority, @enqueueTime, @expirationTime,
                    0, @maxDeliveryCount, '{{}}', @contentType, @messageType,
                    @body, @messageId, @correlationId, @conversationId, @requestId, @initiatorId,
                    @sourceAddress, @destinationAddress, @responseAddress, @faultAddress,
                    @sentTime, @headers, @host, @partitionKey, @routingKey
                FROM {_context.Schema}_queue_subscription qs
                INNER JOIN {_context.Schema}_topic t ON qs.source_topic_id = t.id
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
                enqueueTime,
                maxDeliveryCount = 10
            });
        }

        public override async Task<bool> DeleteMessage(Guid lockId, long messageDeliveryId)
        {
            var sql = $@"
                DELETE FROM {_context.Schema}_message 
                WHERE transport_message_id = @messageDeliveryId AND lock_id = @lockId;
                
                SELECT CHANGES();
            ";

            var result = await ExecuteScalar(sql, new
            {
                messageDeliveryId,
                lockId,
            }, 0L);

            return result > 0;
        }

        public override async Task<bool> DeleteScheduledMessage(Guid tokenId, CancellationToken cancellationToken)
        {
            var sql = $@"
                DELETE FROM {_context.Schema}_message
                WHERE transport_message_id IN (
                    SELECT transport_message_id FROM {_context.Schema}_scheduled_message WHERE token_id = @tokenId
                );
                
                DELETE FROM {_context.Schema}_scheduled_message WHERE token_id = @tokenId;
                
                SELECT CHANGES();
            ";

            var result = await ExecuteScalar(sql, new { tokenId }, 0L);

            return result > 0;
        }

        public override async Task<bool> MoveMessage(Guid lockId, long messageDeliveryId, string queueName, SqlQueueType queueType, SendHeaders sendHeaders)
        {
            IEnumerable<KeyValuePair<string, object>> headers = sendHeaders.GetAll().ToList();
            var headersAsJson = headers.Any() ? JsonSerializer.Serialize(headers, SystemTextJsonMessageSerializer.Options) : null;

            var sql = $@"
                UPDATE {_context.Schema}_message
                SET queue_id = (SELECT id FROM {_context.Schema}_queue WHERE name = @queueName),
                    headers = @headers,
                    consumer_id = NULL,
                    lock_id = NULL,
                    delivery_count = 0
                WHERE transport_message_id = @messageDeliveryId AND lock_id = @lockId;
                
                SELECT CHANGES();
            ";

            var result = await ExecuteScalar(sql, new
            {
                messageDeliveryId,
                lockId,
                queueName,
                headers = headersAsJson
            }, 0L);

            return result > 0;
        }

        public override async Task<bool> RenewLock(Guid lockId, long messageDeliveryId, TimeSpan duration)
        {
            var sql = $@"
                UPDATE {_context.Schema}_message
                SET last_delivered = @now
                WHERE transport_message_id = @messageDeliveryId AND lock_id = @lockId;
                
                SELECT CHANGES();
            ";

            var result = await ExecuteScalar(sql, new
            {
                messageDeliveryId,
                lockId,
                now = DateTime.UtcNow
            }, 0L);

            return result > 0;
        }

        public override async Task<bool> Unlock(Guid lockId, long messageDeliveryId, TimeSpan delay, SendHeaders sendHeaders)
        {
            IEnumerable<KeyValuePair<string, object>> headers = sendHeaders.GetAll().ToList();
            var headersAsJson = headers.Any() ? JsonSerializer.Serialize(headers, SystemTextJsonMessageSerializer.Options) : null;

            var sql = $@"
                UPDATE {_context.Schema}_message
                SET consumer_id = NULL,
                    lock_id = NULL,
                    enqueue_time = @enqueueTime,
                    headers = @headers
                WHERE transport_message_id = @messageDeliveryId AND lock_id = @lockId;
                
                SELECT CHANGES();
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

        protected async Task<T?> Execute<T>(string sql, object? parameters = null)
            where T : struct
        {
            return await _context.Query(async (connection, transaction) =>
            {
                return await connection.QueryFirstOrDefaultAsync<T>(sql, parameters, transaction);
            }, CancellationToken);
        }

        protected async Task<T> ExecuteScalar<T>(string sql, object? parameters, T defaultValue)
            where T : struct
        {
            var result = await Execute<T>(sql, parameters);
            return result ?? defaultValue;
        }

        protected async Task<IEnumerable<T>> Query<T>(string sql, object? parameters, CancellationToken cancellationToken)
        {
            return await _context.Query(async (connection, transaction) =>
            {
                return await connection.QueryAsync<T>(sql, parameters, transaction);
            }, cancellationToken);
        }

        protected async Task ExecuteNonQuery(string sql, object? parameters = null)
        {
            await _context.Query(async (connection, transaction) =>
            {
                await connection.ExecuteAsync(sql, parameters, transaction);
                return 0;
            }, CancellationToken);
        }
    }
}
