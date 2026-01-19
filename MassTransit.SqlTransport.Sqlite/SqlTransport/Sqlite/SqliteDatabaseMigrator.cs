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

            // Create Queue table
            await connection.ExecuteAsync($@"
                CREATE TABLE IF NOT EXISTS {schema}_queue (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT NOT NULL UNIQUE,
                    type INTEGER NOT NULL DEFAULT 1,
                    auto_delete_on_idle_seconds INTEGER,
                    max_delivery_count INTEGER NOT NULL DEFAULT 10,
                    created DATETIME NOT NULL,
                    updated DATETIME NOT NULL
                );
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
                    FOREIGN KEY (destination_queue_id) REFERENCES {schema}_queue(id),
                    UNIQUE (source_topic_id, destination_queue_id, subscription_type, routing_key)
                );
            ");

            // Create Message table
            await connection.ExecuteAsync($@"
                CREATE TABLE IF NOT EXISTS {schema}_message (
                    transport_message_id BLOB PRIMARY KEY,
                    queue_id INTEGER NOT NULL,
                    priority INTEGER NOT NULL DEFAULT 100,
                    enqueue_time DATETIME NOT NULL,
                    expiration_time DATETIME,
                    consumer_id BLOB,
                    lock_id BLOB,
                    delivery_count INTEGER NOT NULL DEFAULT 0,
                    max_delivery_count INTEGER NOT NULL DEFAULT 10,
                    last_delivered DATETIME,
                    transport_headers TEXT NOT NULL,
                    content_type TEXT NOT NULL,
                    message_type TEXT NOT NULL,
                    body TEXT NOT NULL,
                    binary_body BLOB,
                    message_id BLOB,
                    correlation_id BLOB,
                    conversation_id BLOB,
                    request_id BLOB,
                    initiator_id BLOB,
                    source_address TEXT,
                    destination_address TEXT,
                    response_address TEXT,
                    fault_address TEXT,
                    sent_time DATETIME,
                    headers TEXT,
                    host TEXT,
                    partition_key TEXT,
                    routing_key TEXT,
                    FOREIGN KEY (queue_id) REFERENCES {schema}_queue(id)
                );
            ");

            // Create indexes for Message table
            await connection.ExecuteAsync($@"
                CREATE INDEX IF NOT EXISTS IX_{schema}_message_queue_priority 
                ON {schema}_message(queue_id, priority, enqueue_time) 
                WHERE consumer_id IS NULL;
            ");

            await connection.ExecuteAsync($@"
                CREATE INDEX IF NOT EXISTS IX_{schema}_message_lock 
                ON {schema}_message(lock_id) 
                WHERE lock_id IS NOT NULL;
            ");

            await connection.ExecuteAsync($@"
                CREATE INDEX IF NOT EXISTS IX_{schema}_message_partition 
                ON {schema}_message(queue_id, partition_key, priority, enqueue_time) 
                WHERE consumer_id IS NULL AND partition_key IS NOT NULL;
            ");

            // Create Scheduled Message table for scheduled delivery
            await connection.ExecuteAsync($@"
                CREATE TABLE IF NOT EXISTS {schema}_scheduled_message (
                    token_id BLOB PRIMARY KEY,
                    queue_id INTEGER NOT NULL,
                    transport_message_id BLOB NOT NULL UNIQUE,
                    delivery_time DATETIME NOT NULL,
                    FOREIGN KEY (queue_id) REFERENCES {schema}_queue(id),
                    FOREIGN KEY (transport_message_id) REFERENCES {schema}_message(transport_message_id)
                );
            ");

            await connection.ExecuteAsync($@"
                CREATE INDEX IF NOT EXISTS IX_{schema}_scheduled_message_delivery 
                ON {schema}_scheduled_message(delivery_time);
            ");

            _logger.LogInformation("SQLite transport schema created for schema: {Schema}", schema);
        }
    }
}
