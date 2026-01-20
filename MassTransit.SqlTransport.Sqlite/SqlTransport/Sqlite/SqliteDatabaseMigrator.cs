namespace MassTransit.SqlTransport.Sqlite
{
    using System;
    using System.Threading;
    using System.Threading.Tasks;
    using Dapper;
    using Microsoft.Data.Sqlite;
    using Microsoft.Extensions.Logging;
    using Microsoft.Extensions.Options;


    public class SqliteDatabaseMigrator :
        ISqlTransportDatabaseMigrator
    {
        readonly ILogger<SqliteDatabaseMigrator> _logger;
        readonly SqlTransportOptions _options;

        public SqliteDatabaseMigrator(IOptions<SqlTransportOptions> options, ILogger<SqliteDatabaseMigrator> logger)
        {
            _options = options.Value;
            _logger = logger;
        }

        public Task DeleteDatabase(SqlTransportOptions options, CancellationToken cancellationToken)
        {
            // For SQLite, deleting the database means deleting the file
            // This is a destructive operation that should only be used in development/testing
            var builder = SqliteSqlTransportConnection.CreateBuilder(options);
            var dbPath = builder.DataSource;
            
            if (System.IO.File.Exists(dbPath))
            {
                try
                {
                    System.IO.File.Delete(dbPath);
                    
                    // Also delete WAL and SHM files if they exist
                    var walPath = dbPath + "-wal";
                    var shmPath = dbPath + "-shm";
                    
                    if (System.IO.File.Exists(walPath))
                        System.IO.File.Delete(walPath);
                    if (System.IO.File.Exists(shmPath))
                        System.IO.File.Delete(shmPath);
                        
                    _logger.LogInformation("Deleted SQLite database at {DbPath}", dbPath);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Failed to delete SQLite database at {DbPath}", dbPath);
                    throw new InvalidOperationException($"Failed to delete SQLite database at {dbPath}", ex);
                }
            }
            
            return Task.CompletedTask;
        }

        public async Task Create(CancellationToken cancellationToken)
        {
            // For SQLite, database file is created automatically when opened
            _logger.LogInformation("SQLite database will be created automatically on first connection");
            await Task.CompletedTask;
        }

        public async Task CreateDatabase(SqlTransportOptions options, CancellationToken cancellationToken)
        {
            // For SQLite, database file is created automatically when connection opens
            var connection = SqliteSqlTransportConnection.GetDatabaseConnection(options);
            try
            {
                await connection.Open(cancellationToken);
                _logger.LogInformation("SQLite database created at {DataSource}", options.Database ?? "masstransit.db");
            }
            finally
            {
                await connection.DisposeAsync();
            }
        }

        public async Task CreateInfrastructure(SqlTransportOptions options, CancellationToken cancellationToken)
        {
            var connection = SqliteSqlTransportConnection.GetDatabaseConnection(options);

            await connection.Open(cancellationToken);

            try
            {
                await CreateSchema(connection.Connection, options.Schema ?? "transport", cancellationToken);
                _logger.LogInformation("SQLite transport database schema created successfully");
            }
            finally
            {
                await connection.DisposeAsync();
            }
        }

        public async Task CreateSchemaIfNotExist(SqlTransportOptions options, CancellationToken cancellationToken)
        {
            // SQLite doesn't have schemas like SQL Server/PostgreSQL
            // We just ensure the schema name is stored in options for table prefixing
            _logger.LogInformation("SQLite uses table prefixes instead of schemas, using schema name: {Schema}", options.Schema ?? "transport");  
            await Task.CompletedTask;
        }

        public Task Delete(CancellationToken cancellationToken)
        {
            // For SQLite, deleting means deleting the database file
            // This is typically not done in production
            _logger.LogWarning("Delete database operation is not implemented for SQLite");
            return Task.CompletedTask;
        }

        async Task CreateSchema(SqliteConnection connection, string schema, CancellationToken cancellationToken)
        {

            // Enable WAL mode
            await connection.ExecuteAsync("PRAGMA journal_mode=WAL;");

            // Create Queue table (with type: 1=Normal, 2=Error, 3=DeadLetter)
            await connection.ExecuteAsync($@"
                CREATE TABLE IF NOT EXISTS {schema}_queue (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT NOT NULL,
                    type INTEGER NOT NULL DEFAULT 1,
                    auto_delete_on_idle_seconds INTEGER,
                    max_delivery_count INTEGER NOT NULL DEFAULT 10,
                    created DATETIME NOT NULL,
                    updated DATETIME NOT NULL,
                    UNIQUE(name, type)
                );
            ");

            // Create index for queue name lookup
            await connection.ExecuteAsync($@"
                CREATE INDEX IF NOT EXISTS IX_{schema}_queue_name_type 
                ON {schema}_queue(name, type);
            ");

            // Create Topic table
            await connection.ExecuteAsync($@"
                CREATE TABLE IF NOT EXISTS {schema}_topic (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT NOT NULL UNIQUE,
                    created DATETIME NOT NULL,
                    updated DATETIME NOT NULL
                );
            ");

            // Create Topic Subscription table
            await connection.ExecuteAsync($@"
                CREATE TABLE IF NOT EXISTS {schema}_topic_subscription (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    source_topic_id INTEGER NOT NULL,
                    destination_topic_id INTEGER NOT NULL,
                    subscription_type INTEGER NOT NULL,
                    routing_key TEXT NOT NULL DEFAULT '',
                    filter TEXT NOT NULL DEFAULT '{{}}',
                    created DATETIME NOT NULL,
                    updated DATETIME NOT NULL,
                    FOREIGN KEY (source_topic_id) REFERENCES {schema}_topic(id),
                    FOREIGN KEY (destination_topic_id) REFERENCES {schema}_topic(id),
                    UNIQUE (source_topic_id, destination_topic_id, subscription_type, routing_key)
                );
            ");

            // Create Queue Subscription table
            await connection.ExecuteAsync($@"
                CREATE TABLE IF NOT EXISTS {schema}_queue_subscription (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    source_topic_id INTEGER NOT NULL,
                    destination_queue_id INTEGER NOT NULL,
                    subscription_type INTEGER NOT NULL,
                    routing_key TEXT NOT NULL DEFAULT '',
                    filter TEXT NOT NULL DEFAULT '{{}}',
                    created DATETIME NOT NULL,
                    updated DATETIME NOT NULL,
                    FOREIGN KEY (source_topic_id) REFERENCES {schema}_topic(id),
                    FOREIGN KEY (destination_queue_id) REFERENCES {schema}_queue(id) ON DELETE CASCADE,
                    UNIQUE (source_topic_id, destination_queue_id, subscription_type, routing_key)
                );
            ");

            // Create Message table (stores message body only, like SQL Server)
            // Guid 컬럼은 TEXT로 저장 (Dapper 호환성)
            await connection.ExecuteAsync($@"
                CREATE TABLE IF NOT EXISTS {schema}_message (
                    transport_message_id TEXT NOT NULL PRIMARY KEY,
                    content_type TEXT,
                    message_type TEXT,
                    body TEXT,
                    binary_body BLOB,
                    message_id TEXT,
                    correlation_id TEXT,
                    conversation_id TEXT,
                    request_id TEXT,
                    initiator_id TEXT,
                    source_address TEXT,
                    destination_address TEXT,
                    response_address TEXT,
                    fault_address TEXT,
                    sent_time TEXT,
                    headers TEXT,
                    host TEXT,
                    scheduling_token_id TEXT
                );
            ");

            // Create index for scheduling token lookup
            await connection.ExecuteAsync($@"
                CREATE INDEX IF NOT EXISTS IX_{schema}_message_scheduling_token 
                ON {schema}_message(scheduling_token_id) 
                WHERE scheduling_token_id IS NOT NULL AND scheduling_token_id != '';
            ");

            // Create MessageDelivery table (stores delivery state, like SQL Server)
            // Guid 컬럼은 TEXT로 저장 (Dapper 호환성)
            await connection.ExecuteAsync($@"
                CREATE TABLE IF NOT EXISTS {schema}_message_delivery (
                    message_delivery_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    transport_message_id TEXT NOT NULL,
                    queue_id INTEGER NOT NULL,
                    priority INTEGER NOT NULL DEFAULT 100,
                    enqueue_time TEXT NOT NULL,
                    expiration_time TEXT,
                    partition_key TEXT,
                    routing_key TEXT,
                    consumer_id TEXT,
                    lock_id TEXT,
                    delivery_count INTEGER NOT NULL DEFAULT 0,
                    max_delivery_count INTEGER NOT NULL DEFAULT 10,
                    last_delivered TEXT,
                    transport_headers TEXT NOT NULL DEFAULT '{{}}',
                    FOREIGN KEY (transport_message_id) REFERENCES {schema}_message(transport_message_id) ON DELETE CASCADE,
                    FOREIGN KEY (queue_id) REFERENCES {schema}_queue(id) ON DELETE CASCADE
                );
            ");

            // Create indexes for MessageDelivery table
            await connection.ExecuteAsync($@"
                CREATE INDEX IF NOT EXISTS IX_{schema}_message_delivery_fetch 
                ON {schema}_message_delivery(queue_id, priority, enqueue_time, message_delivery_id)
                WHERE consumer_id IS NULL;
            ");

            await connection.ExecuteAsync($@"
                CREATE INDEX IF NOT EXISTS IX_{schema}_message_delivery_fetch_part 
                ON {schema}_message_delivery(queue_id, partition_key, priority, enqueue_time, message_delivery_id)
                WHERE consumer_id IS NULL AND partition_key IS NOT NULL;
            ");

            await connection.ExecuteAsync($@"
                CREATE INDEX IF NOT EXISTS IX_{schema}_message_delivery_lock 
                ON {schema}_message_delivery(lock_id) 
                WHERE lock_id IS NOT NULL;
            ");

            await connection.ExecuteAsync($@"
                CREATE INDEX IF NOT EXISTS IX_{schema}_message_delivery_transport 
                ON {schema}_message_delivery(transport_message_id);
            ");

            // Create Scheduled Message table for scheduled delivery
            await connection.ExecuteAsync($@"
                CREATE TABLE IF NOT EXISTS {schema}_scheduled_message (
                    token_id TEXT PRIMARY KEY,
                    queue_id INTEGER NOT NULL,
                    transport_message_id TEXT NOT NULL,
                    delivery_time TEXT NOT NULL,
                    FOREIGN KEY (queue_id) REFERENCES {schema}_queue(id) ON DELETE CASCADE,
                    FOREIGN KEY (transport_message_id) REFERENCES {schema}_message(transport_message_id) ON DELETE CASCADE
                );
            ");

            await connection.ExecuteAsync($@"
                CREATE INDEX IF NOT EXISTS IX_{schema}_scheduled_message_delivery 
                ON {schema}_scheduled_message(delivery_time);
            ");

            // Create QueueMetric tables for metrics tracking
            await connection.ExecuteAsync($@"
                CREATE TABLE IF NOT EXISTS {schema}_queue_metric_capture (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    captured DATETIME NOT NULL,
                    queue_id INTEGER NOT NULL,
                    consume_count INTEGER NOT NULL DEFAULT 0,
                    error_count INTEGER NOT NULL DEFAULT 0,
                    dead_letter_count INTEGER NOT NULL DEFAULT 0,
                    FOREIGN KEY (queue_id) REFERENCES {schema}_queue(id) ON DELETE CASCADE
                );
            ");

            await connection.ExecuteAsync($@"
                CREATE TABLE IF NOT EXISTS {schema}_queue_metric (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    start_time DATETIME NOT NULL,
                    duration INTEGER NOT NULL,
                    queue_id INTEGER NOT NULL,
                    consume_count INTEGER NOT NULL DEFAULT 0,
                    error_count INTEGER NOT NULL DEFAULT 0,
                    dead_letter_count INTEGER NOT NULL DEFAULT 0,
                    FOREIGN KEY (queue_id) REFERENCES {schema}_queue(id) ON DELETE CASCADE,
                    UNIQUE(start_time, duration, queue_id)
                );
            ");

            _logger.LogInformation("SQLite transport schema created for schema: {Schema}", schema);
        }
    }
}
