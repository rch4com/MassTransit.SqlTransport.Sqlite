namespace MassTransit.SqlTransport.Sqlite
{
    using Configuration;


    public static class SqliteSqlTransportOptionsExtensions
    {
        public static SqlTransportOptions UseSqlite(this SqlTransportOptions options)
        {
            // SQLite-specific default settings
            if (string.IsNullOrWhiteSpace(options.Schema))
                options.Schema = "transport";

            if (string.IsNullOrWhiteSpace(options.Role))
                options.Role = "transport";

            return options;
        }
    }
}
