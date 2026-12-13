using Microsoft.Data.Sqlite;
using Polars.CSharp;

namespace QMS.Core;

/// <summary>Reads the warehouse master database. Connections are read-only: the data cannot be extracted again.</summary>
public sealed class WarehouseDb(string path)
{
    private readonly string _connectionString = new SqliteConnectionStringBuilder
    {
        DataSource = path,
        Mode = SqliteOpenMode.ReadOnly,
    }.ToString();

    public DataFrame Query(string sql)
    {
        using var connection = new SqliteConnection(_connectionString);
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = command.ExecuteReader();
        return DataFrame.ReadDatabase(reader);
    }
}
