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
    private bool _failed;

    public DuckDbAdbc(string path)
    {
        _driver = CAdbcDriverImporter.Load(LibraryPath(), "duckdb_adbc_init");
        _database = _driver.Open(new Dictionary<string, string> { ["path"] = path });
        _connection = _database.Connect(new Dictionary<string, string>());
    }

    public bool IsInTransaction { get; private set; }

    /// <summary>
    /// Runs <paramref name="work"/> in a transaction: all it does here is kept when it returns, and nothing when it throws.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// A transaction is open already, or <paramref name="work"/> caught the failure of a statement and went on: nothing was kept then.
    /// </exception>
    public void InTransaction(Action work)
    {
        if (IsInTransaction) throw new InvalidOperationException("A transaction is open already; they do not nest.");
        Run("BEGIN TRANSACTION");
        IsInTransaction = true;
        _failed = false;
        try
        {
            work();
            // After a failed statement DuckDB takes a COMMIT without an error and discards everything.
            if (_failed) throw new InvalidOperationException("A statement failed in the transaction and the failure was caught: nothing is committed.");
            Run("COMMIT");
        }
        catch (Exception failure)
        {
            try { Run("ROLLBACK"); }
            // A failed COMMIT has ended the transaction itself. What went wrong first is what matters.
            catch (Exception rollback) { failure.Data["Rollback"] = rollback.Message; }
            throw;
        }
        finally
        {
            IsInTransaction = false;
        }
    }

    public void Execute(string sql) => Watched(() => Run(sql));

    /// <summary>Runs an INSERT, UPDATE or DELETE.</summary>
    /// <returns>The number of rows it touched.</returns>
    public long Modify(string sql)
    {
        using DataFrame count = Query(sql);
        return Convert.ToInt64(count["Count"][0]);
    }

    public DataFrame Query(string sql)
    {
        DataFrame? result = null;
        Watched(() => result = DataFrame.ReadAdbc(_connection, sql));
        return result!;
    }

    /// <summary>Appends <paramref name="rows"/> to a table. The driver reports no row count: count the rows to check.</summary>
    public void Append(string table, DataFrame rows) => Watched(() => rows.WriteToAdbc(_connection, table, AdbcIngestMode.Append));

    private void Run(string sql)
    {
        using var statement = _connection.CreateStatement();
        statement.SqlQuery = sql;
        statement.ExecuteUpdate();
    }

    private void Watched(Action work)
    {
        try { work(); }
        catch
        {
            _failed = true;
            throw;
        }
    }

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
