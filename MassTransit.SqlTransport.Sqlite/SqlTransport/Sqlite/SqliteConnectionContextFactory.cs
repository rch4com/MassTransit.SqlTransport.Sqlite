namespace MassTransit.SqlTransport.Sqlite
{
    using Configuration;
    using Transports;


    public class SqliteConnectionContextFactory :
        ConnectionContextFactory
    {
        readonly ISqlHostConfiguration _hostConfiguration;
        readonly SqliteSqlHostSettings _hostSettings;

        public SqliteConnectionContextFactory(ISqlHostConfiguration hostConfiguration)
        {
            _hostConfiguration = hostConfiguration;
            _hostSettings = hostConfiguration.Settings as SqliteSqlHostSettings
                ?? throw new ConfigurationException("The host settings were not of the expected type");
        }

        protected override ConnectionContext CreateConnection(ITransportSupervisor<ConnectionContext> supervisor)
        {
            return new SqliteDbConnectionContext(_hostConfiguration, supervisor);
        }
    }
}
