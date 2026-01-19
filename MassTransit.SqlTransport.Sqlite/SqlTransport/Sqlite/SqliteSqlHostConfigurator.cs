namespace MassTransit.SqlTransport.Sqlite
{
    using System;
    using Configuration;


    public class SqliteSqlHostConfigurator :
        SqlHostConfigurator,
        ISqliteSqlHostConfigurator
    {
        readonly SqliteSqlHostSettings _settings;

        public SqliteSqlHostConfigurator(SqliteSqlHostSettings settings)
            : base(settings)
        {
            _settings = settings;
        }

        public SqliteSqlHostConfigurator(Uri hostAddress)
            : this(new SqliteSqlHostSettings(hostAddress))
        {
        }

        public SqliteSqlHostConfigurator(SqlTransportOptions options)
            : this(new SqliteSqlHostSettings(options))
        {
        }

        public SqliteSqlHostConfigurator(string connectionString)
            : this(new SqliteSqlHostSettings(connectionString))
        {
        }

        public SqlHostSettings Settings => _settings;

        public override string? ConnectionString
        {
            set => _settings.ConnectionString = value;
        }
    }
}
