using System.Runtime.CompilerServices;
using System.Security.Cryptography;
using DuckDB.NET.Data;
using Microsoft.Data.Sqlite;
using QMS.Core.Storage;

namespace QMS.Tests;

/// <summary>Facts about the real warehouse database, which is not in the repository.</summary>
public sealed class WarehouseFactAttribute : FactAttribute
{
    public WarehouseFactAttribute()
    {
        if (!File.Exists(Database)) Skip = $"{Database} is not on this machine.";
    }

    public static string Database { get; } = Path.GetFullPath(Path.Combine(Here(), "../../data/WHMaster.db"));

    private static string Here([CallerFilePath] string file = "") => Path.GetDirectoryName(file)!;
}

public sealed class SqliteImportTests : IDisposable
{
    private readonly string _folder = Directory.CreateTempSubdirectory("qms-import-").FullName;

    private string Source => Path.Combine(_folder, "source.db");
    private string Target => Path.Combine(_folder, "target.duckdb");

    public void Dispose() => Directory.Delete(_folder, recursive: true);

    private void Given(string sql)
    {
        using var connection = new SqliteConnection($"Data Source={Source};Pooling=False");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    private static object?[][] Query(string path, string sql)
    {
        using var connection = new DuckDBConnection($"Data Source={path};ACCESS_MODE=READ_ONLY");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        using var reader = command.ExecuteReader();
        List<object?[]> rows = [];
        while (reader.Read()) rows.Add([.. Enumerable.Range(0, reader.FieldCount).Select(i => reader.IsDBNull(i) ? null : reader.GetValue(i))]);
        return [.. rows];
    }

    [Fact]
    public void Values_keep_their_meaning_whatever_the_first_row_holds()
    {
        Given("""
            CREATE TABLE MRP_ORDERS (ITEMNUM TEXT PRIMARY KEY, NetRequirement INTEGER, CalcDate TEXT, CV REAL, Note TEXT, N INTEGER NOT NULL DEFAULT 1);
            INSERT INTO MRP_ORDERS VALUES
                ('0017', 3, NULL, NULL, NULL, 9007199254740993),
                ('b', 2.75, '2025-07-18', 9e999, '', -1),
                ('c', NULL, '2024-02-29', 0.1, '1234-05-00', 0),
                ('ｽﾃｨ', -0.5, '2025-07-18', 2, ' x ', 0);
            CREATE TABLE EMPTY_LOG (ID TEXT, At DATE);
            """);

        IReadOnlyList<ImportedTable> tables = SqliteImport.Run(Source, Target);

        Assert.Equal([new("EMPTY_LOG", 0, 2), new("MRP_ORDERS", 4, 6)], tables);
        Assert.Equal(
            [
                ["0017", 3.0, null, null, null, 9007199254740993L],
                ["b", 2.75, new DateOnly(2025, 7, 18), double.PositiveInfinity, "", -1L],
                ["c", null, new DateOnly(2024, 2, 29), 0.1, "1234-05-00", 0L],
                ["ｽﾃｨ", -0.5, new DateOnly(2025, 7, 18), 2.0, " x ", 0L],
            ],
            Query(Target, "SELECT * FROM MRP_ORDERS ORDER BY rowid"));
        Assert.Equal([["ITEMNUM", "VARCHAR"], ["NetRequirement", "DOUBLE"], ["CalcDate", "DATE"], ["CV", "DOUBLE"], ["Note", "VARCHAR"], ["N", "BIGINT"]],
            Query(Target, "SELECT column_name, data_type FROM information_schema.columns WHERE table_name = 'MRP_ORDERS' ORDER BY ordinal_position"));
        Assert.Equal([["PRIMARY KEY(ITEMNUM)"]],
            Query(Target, "SELECT constraint_text FROM duckdb_constraints() WHERE constraint_type = 'PRIMARY KEY'"));
    }

    [Fact]
    public void Change_logs_get_timestamps_where_they_had_dates()
    {
        Given("""
            CREATE TABLE CHANGELOG_IIM (ITEMNUM TEXT, CHANGE_DATE DATE NOT NULL, PRIMARY KEY (ITEMNUM, CHANGE_DATE));
            INSERT INTO CHANGELOG_IIM VALUES ('a', '2024-02-29');
            CREATE TABLE DEMANDHISTORY_RAW (LORD TEXT, CHANGE_DATE DATE);
            INSERT INTO DEMANDHISTORY_RAW VALUES ('1', '2024-02-29');
            """);

        SqliteImport.Run(Source, Target);

        Assert.Equal([["a", new DateTime(2024, 2, 29)]], Query(Target, "SELECT * FROM CHANGELOG_IIM"));
        Assert.Equal([["1", new DateOnly(2024, 2, 29)]], Query(Target, "SELECT * FROM DEMANDHISTORY_RAW"));
    }

    [Theory]
    [InlineData("CREATE TABLE T (N INTEGER); INSERT INTO T VALUES (3), (2.75)", "T.N")]
    [InlineData("CREATE TABLE T (N INTEGER); INSERT INTO T VALUES (3), ('abc')", "T.N")]
    [InlineData("CREATE TABLE T (X REAL); INSERT INTO T VALUES (1.5), ('n/a')", "T.X")]
    [InlineData("CREATE TABLE T (D DATE); INSERT INTO T VALUES ('2025-07-18'), (20250718)", "T.D")]
    [InlineData("CREATE TABLE T (D DATE); INSERT INTO T VALUES ('2025-07-18'), ('2025-02-30')", "2025-02-30")]
    [InlineData("CREATE TABLE T (D DATE); INSERT INTO T VALUES ('2025-07-18'), (' 2025-07-18 ')", " 2025-07-18 ")]
    [InlineData("CREATE TABLE T (D DATE); INSERT INTO T VALUES ('2025-07-18'), ('2025-07-18 10:30:00')", "2025-07-18 10:30:00")]
    [InlineData("CREATE TABLE T (D DATE); INSERT INTO T VALUES ('2025-07-18'), ('')", "Table T: ")]
    public void A_value_its_type_cannot_hold_stops_the_import(string sql, string named)
    {
        Given(sql);

        var refusal = Assert.ThrowsAny<Exception>(() => SqliteImport.Run(Source, Target));

        Assert.Contains(named, refusal.ToString());
        Assert.Equal([Source], Directory.GetFiles(_folder)); // no half-made database
    }

    [Fact]
    public void An_existing_database_is_replaced_only_when_asked()
    {
        Given("CREATE TABLE T (N INTEGER); INSERT INTO T VALUES (1)");
        SqliteImport.Run(Source, Target);
        Given("INSERT INTO T VALUES (2)");

        Assert.Throws<IOException>(() => SqliteImport.Run(Source, Target));
        Assert.Equal([[1L]], Query(Target, "SELECT count(*) FROM T"));

        SqliteImport.Run(Source, Target, replace: true);
        Assert.Equal([[2L]], Query(Target, "SELECT count(*) FROM T"));
    }

    [WarehouseFact]
    public void The_warehouse_is_imported_whole_and_left_untouched()
    {
        byte[] before = SHA256.HashData(File.ReadAllBytes(WarehouseFactAttribute.Database));

        IReadOnlyList<ImportedTable> tables = SqliteImport.Run(WarehouseFactAttribute.Database, Target);

        Assert.Equal(34, tables.Count);
        Assert.Equal(28873, tables.Single(t => t.Name == "DEMANDHISTORY").Rows);
        Assert.Equal([[new DateOnly(2024, 1, 4), new DateOnly(2025, 7, 18)]], Query(Target, "SELECT min(LODTE), max(LODTE) FROM DEMANDHISTORY"));
        Assert.Equal([["CHANGELOG_IIM"], ["CHANGELOG_ITEM_DEMANDTYPE"], ["CHANGELOG_IWI"], ["DEMANDCHANGELOG"]],
            Query(Target, "SELECT table_name FROM information_schema.columns WHERE column_name = 'CHANGE_DATE' AND data_type = 'TIMESTAMP' ORDER BY table_name"));
        Assert.Equal([[76L]], Query(Target, "SELECT count(*) FROM MRP_ORDERS WHERE NetRequirement <> trunc(NetRequirement)"));
        Assert.Equal([[3518L]], Query(Target, "SELECT count(*) FROM ITEM_DEMAND_TYPE WHERE isinf(CV)"));
        Assert.Equal(before, SHA256.HashData(File.ReadAllBytes(WarehouseFactAttribute.Database)));
    }
}
