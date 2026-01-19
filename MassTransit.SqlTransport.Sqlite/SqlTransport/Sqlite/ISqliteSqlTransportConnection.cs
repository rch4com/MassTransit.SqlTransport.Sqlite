namespace MassTransit.SqlTransport.Sqlite;

using Microsoft.Data.Sqlite;


public interface ISqliteSqlTransportConnection :
    ISqlTransportConnection
{
    SqliteConnection Connection { get; }
}
