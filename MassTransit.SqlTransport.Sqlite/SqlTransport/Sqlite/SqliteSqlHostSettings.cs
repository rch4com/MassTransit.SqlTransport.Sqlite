namespace MassTransit.SqlTransport.Sqlite
{
    using System;
    using Configuration;
    using Microsoft.Data.Sqlite;


    public class SqliteSqlHostSettings :
        ConfigurationSqlHostSettings
    {
        SqliteConnectionStringBuilder? _builder;

        public SqliteSqlHostSettings(Uri hostAddress)
            : base(hostAddress)
        {
            var address = new SqlHostAddress(hostAddress);
            
            // For SQLite, the host is typically the file path
            Database = address.Host;
        }

        public SqliteSqlHostSettings(string connectionString)
            : base(new Uri("db://localhost"))
        {
            ConnectionString = connectionString;
        }

        public SqliteSqlHostSettings(SqlTransportOptions options)
            : base(new Uri("db://localhost"))
        {
            var builder = SqliteSqlTransportConnection.CreateBuilder(options);

            Database = builder.DataSource;
            Schema = options.Schema;

            _builder = builder;

            if (options.ConnectionLimit.HasValue)
                ConnectionLimit = options.ConnectionLimit.Value;

            MaintenanceEnabled = !options.DisableMaintenance;
        }

        public string? ConnectionString
        {
            set
            {
                var builder = new SqliteConnectionStringBuilder(value);

                Database = builder.DataSource;

                _builder = builder;
            }
        }

        public override ConnectionContextFactory CreateConnectionContextFactory(ISqlHostConfiguration hostConfiguration)
        {
            return new SqliteConnectionContextFactory(hostConfiguration);
        }

        public string GetConnectionString()
        {
            var builder = _builder ??= new SqliteConnectionStringBuilder
            {
                DataSource = Database ?? "masstransit.db",
                Cache = SqliteCacheMode.Shared
            };

            return builder.ToString();
        }
    }
}
