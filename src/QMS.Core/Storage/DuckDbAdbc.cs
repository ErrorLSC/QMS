using System.Runtime.InteropServices;
using Apache.Arrow.Adbc;
using Apache.Arrow.Adbc.C;
using Polars.CSharp;

namespace QMS.Core.Storage;

/// <summary>A DuckDB file through its ADBC driver: frames go in and out as Arrow, without a row in between.</summary>
public sealed class DuckDbAdbc : IDisposable
{
    private readonly AdbcDriver _driver;
    private readonly AdbcDatabase _database;
    private readonly AdbcConnection _connection;

    public DuckDbAdbc(string path)
    {
        _driver = CAdbcDriverImporter.Load(LibraryPath(), "duckdb_adbc_init");
        _database = _driver.Open(new Dictionary<string, string> { ["path"] = path });
        _connection = _database.Connect(new Dictionary<string, string>());
    }

    public void Execute(string sql)
    {
        using var statement = _connection.CreateStatement();
        statement.SqlQuery = sql;
        statement.ExecuteUpdate();
    }

    public DataFrame Query(string sql) => DataFrame.ReadAdbc(_connection, sql);

    /// <summary>Appends <paramref name="rows"/> to a table. The driver reports no row count: count the rows to check.</summary>
    public void Append(string table, DataFrame rows) => rows.WriteToAdbc(_connection, table, AdbcIngestMode.Append);

    public void Dispose()
    {
        _connection.Dispose();
        _database.Dispose();
        _driver.Dispose();
    }

    /// <summary>The library DuckDB.NET ships: beside the application, or under runtimes/&lt;rid&gt;/native.</summary>
    private static string LibraryPath()
    {
        (string os, string file) = OperatingSystem.IsWindows() ? ("win", "duckdb.dll")
            : OperatingSystem.IsMacOS() ? ("osx", "libduckdb.dylib")
            : ("linux", "libduckdb.so");
        string architecture = RuntimeInformation.ProcessArchitecture is Architecture.Arm64 ? "arm64" : "x64";
        string root = AppContext.BaseDirectory;
        string[] candidates =
        [
            Path.Combine(root, file),
            Path.Combine(root, "runtimes", $"{os}-{architecture}", "native", file),
            Path.Combine(root, "runtimes", os, "native", file),
        ];
        return candidates.FirstOrDefault(File.Exists)
            ?? throw new FileNotFoundException($"DuckDB's library was not found; looked for {string.Join(", ", candidates)}.");
    }
}
