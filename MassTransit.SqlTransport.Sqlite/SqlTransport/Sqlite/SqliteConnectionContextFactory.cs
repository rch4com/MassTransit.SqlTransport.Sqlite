namespace MassTransit.SqlTransport.Sqlite
{
    using Configuration;
    using Transports;


    public class SqliteConnectionContextFactory :
        ConnectionContextFactory
    {
        readonly ISqlHostConfiguration _hostConfiguration;

        public SqliteConnectionContextFactory(ISqlHostConfiguration hostConfiguration)
        {
            _hostConfiguration = hostConfiguration;

            // 설정 타입 검증 (SqliteDbConnectionContext에서도 동일하게 검증함)
            if (hostConfiguration.Settings is not SqliteSqlHostSettings)
                throw new ConfigurationException("The host settings were not of the expected type");
        }

        protected override ConnectionContext CreateConnection(ITransportSupervisor<ConnectionContext> supervisor)
        {
            return new SqliteDbConnectionContext(_hostConfiguration, supervisor);
        }
    }
}
