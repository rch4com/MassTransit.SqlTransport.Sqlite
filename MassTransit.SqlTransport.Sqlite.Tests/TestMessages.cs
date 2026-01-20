using System;

namespace MassTransit.SqlTransport.Sqlite.Tests
{
    public record PingMessage(Guid Id, string Message);
}
