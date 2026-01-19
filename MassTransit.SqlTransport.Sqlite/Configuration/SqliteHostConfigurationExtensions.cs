namespace MassTransit
{
    using System;
    using Microsoft.Extensions.DependencyInjection;
    using Microsoft.Extensions.Options;
    using SqlTransport.Sqlite;


    public static class SqliteHostConfigurationExtensions
    {
        /// <summary>
        /// Configures the database transport to use SQLite as the storage engine
        /// </summary>
        /// <param name="configurator"></param>
        /// <param name="hostAddress">The MassTransit host address of the database</param>
        /// <param name="configure"></param>
        public static void UseSqlite(this ISqlBusFactoryConfigurator configurator, Uri hostAddress, Action<ISqlHostConfigurator>? configure = null)
        {
            var hostConfigurator = new SqliteSqlHostConfigurator(hostAddress);

            configure?.Invoke(hostConfigurator);

            configurator.Host(hostConfigurator.Settings);
        }

        /// <summary>
        /// Configures the database transport to use SQLite as the storage engine
        /// </summary>
        /// <param name="configurator"></param>
        /// <param name="context">The bus registration context, used to retrieve the DbTransportOptions</param>
        /// <param name="configure"></param>
        public static void UseSqlite(this ISqlBusFactoryConfigurator configurator, IBusRegistrationContext context,
            Action<ISqlHostConfigurator>? configure = null)
        {
            var hostConfigurator = new SqliteSqlHostConfigurator(context.GetRequiredService<IOptions<SqlTransportOptions>>().Value);

            configure?.Invoke(hostConfigurator);

            configurator.Host(hostConfigurator.Settings);
        }

        /// <summary>
        /// Configures the database transport to use SQLite as the storage engine
        /// </summary>
        /// <param name="configurator"></param>
        /// <param name="connectionString">A valid SQLite connection string</param>
        /// <param name="configure"></param>
        public static void UseSqlite(this ISqlBusFactoryConfigurator configurator, string connectionString, Action<ISqlHostConfigurator>? configure = null)
        {
            var hostConfigurator = new SqliteSqlHostConfigurator(connectionString);

            configure?.Invoke(hostConfigurator);

            configurator.Host(hostConfigurator.Settings);
        }
    }
}
