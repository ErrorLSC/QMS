using System.Security.Cryptography;
using Microsoft.Data.Sqlite;
using Polars.CSharp;
using QMS.Core.Storage;
using Pl = Polars.CSharp.Polars;

namespace QMS.Tests;

public sealed class WarehouseSourceTests : IDisposable
{
    private readonly string _folder = Directory.CreateTempSubdirectory("qms-source-").FullName;

    private string Source => Path.Combine(_folder, "source.db");

    public void Dispose() => Directory.Delete(_folder, recursive: true);

    private void Given(string sql)
    {
        using var connection = new SqliteConnection($"Data Source={Source};Pooling=False");
        connection.Open();
        using var command = connection.CreateCommand();
        command.CommandText = sql;
        command.ExecuteNonQuery();
    }

    private (SourceTable Table, DataFrame Rows) Read(string name)
    {
        using SqliteConnection source = WarehouseSource.Open(Source);
        SourceTable table = SourceTable.ReadAll(source).Single(t => t.Name == name);
        return (table, WarehouseSource.Typed(source, table));
    }

    private static object?[][] Rows(DataFrame frame) =>
        [.. Enumerable.Range(0, (int)frame.Height).Select(i => frame.Columns.Select(c => frame[c][i]).ToArray())];

    private static string[] Types(DataFrame frame)
    {
        using PolarsSchema schema = frame.Schema;
        return [.. frame.Columns.Select(c => $"{c} {schema[c]}")];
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

        var (table, rows) = Read("MRP_ORDERS");
        using (rows)
        {
            Assert.Equal(
                [
                    ["0017", 3.0, null, null, null, 9007199254740993L],
                    ["b", 2.75, new DateOnly(2025, 7, 18), double.PositiveInfinity, "", -1L],
                    ["c", null, new DateOnly(2024, 2, 29), 0.1, "1234-05-00", 0L],
                    ["ｽﾃｨ", -0.5, new DateOnly(2025, 7, 18), 2.0, " x ", 0L],
                ],
                Rows(rows));
            Assert.Equal(["ITEMNUM str", "NetRequirement f64", "CalcDate date", "CV f64", "Note str", "N i64"], Types(rows));
            Assert.Equal(["ITEMNUM"], table.PrimaryKey);
        }
        var (_, empty) = Read("EMPTY_LOG");
        using (empty) Assert.Equal(["ID str", "At date"], Types(empty));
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

        var (_, log) = Read("CHANGELOG_IIM");
        using (log) Assert.Equal([["a", new DateTime(2024, 2, 29)]], Rows(log));
        var (_, raw) = Read("DEMANDHISTORY_RAW");
        using (raw) Assert.Equal([["1", new DateOnly(2024, 2, 29)]], Rows(raw));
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
    public void A_value_its_type_cannot_hold_stops_the_read(string sql, string named)
    {
        Given(sql);

        var refusal = Assert.ThrowsAny<Exception>(() => Read("T"));

        Assert.Contains(named, refusal.ToString());
    }

    [WarehouseFact]
    public void The_warehouse_is_read_whole_and_left_untouched()
    {
        byte[] before = SHA256.HashData(File.ReadAllBytes(WarehouseFactAttribute.Database));

        IReadOnlyList<SourceTable> tables = Warehouse.Tables();
        Dictionary<string, long> heights = [];
        List<string> timestamped = [];
        foreach (SourceTable table in tables)
        {
            using DataFrame rows = Warehouse.Table(table.Name);
            heights[table.Name] = rows.Height;
            using PolarsSchema schema = rows.Schema;
            if (rows.Columns.Contains("CHANGE_DATE") && schema["CHANGE_DATE"].ToString().StartsWith("datetime")) timestamped.Add(table.Name);
        }

        Assert.Equal(34, tables.Count);
        Assert.Equal(28873, heights["DEMANDHISTORY"]);
        using (DataFrame demand = Warehouse.Table("DEMANDHISTORY"))
        using (DataFrame span = demand.Select(Pl.Col("LODTE").Min().Alias("first"), Pl.Col("LODTE").Max().Alias("last")))
            Assert.Equal([[new DateOnly(2024, 1, 4), new DateOnly(2025, 7, 18)]], Rows(span));
        Assert.Equal(["CHANGELOG_IIM", "CHANGELOG_ITEM_DEMANDTYPE", "CHANGELOG_IWI", "DEMANDCHANGELOG"], timestamped.Order());
        using (DataFrame mrp = Warehouse.Table("MRP_ORDERS"))
        using (DataFrame fractions = mrp.Filter(Pl.Col("NetRequirement") != Pl.Col("NetRequirement").Floor()))
            Assert.Equal(76, fractions.Height);
        using (DataFrame types = Warehouse.Table("ITEM_DEMAND_TYPE"))
        using (DataFrame infinite = types.Filter(Pl.Col("CV").IsInfinite()))
            Assert.Equal(3518, infinite.Height);
        Assert.Equal(before, SHA256.HashData(File.ReadAllBytes(WarehouseFactAttribute.Database)));
    }
}
