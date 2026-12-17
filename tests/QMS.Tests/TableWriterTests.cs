using Polars.CSharp;
using QMS.Core.Changes;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class TableWriterTests : IDisposable
{
    private static readonly DateTime Morning = new(2025, 7, 18, 9, 0, 0), Evening = new(2025, 7, 18, 18, 30, 0, 250);
    private static readonly DeltaRules Rules = new(["Item"], Monitored: ["Days"], Excluded: ["CalcDate"]);

    private readonly string _folder = Directory.CreateTempSubdirectory("qms-write-").FullName;
    private readonly DuckDbAdbc _database;
    private readonly TableWriter _writer;

    public TableWriterTests()
    {
        _database = new(Path.Combine(_folder, "t.duckdb"));
        _writer = new(_database);
        _database.Execute("""
            CREATE TABLE T (Note VARCHAR DEFAULT 'by default', "Days" BIGINT, "Item" VARCHAR PRIMARY KEY, CalcDate DATE);
            """);
        _database.Execute("INSERT INTO T VALUES ('kept', 1, 'a', '2025-01-01'), ('kept', 2, 'b', '2025-01-01'), ('kept', NULL, 'c', '2025-01-01')");
        _database.Execute("""
            CREATE TABLE T_LOG (Item VARCHAR, CHANGE_DATE TIMESTAMP, FIELD_NAME VARCHAR, OLD_VALUE VARCHAR, NEW_VALUE VARCHAR, CHANGE_REASON VARCHAR,
                PRIMARY KEY (Item, FIELD_NAME, CHANGE_DATE))
            """);
    }

    public void Dispose()
    {
        _database.Dispose();
        Directory.Delete(_folder, recursive: true);
    }

    private static DataFrame Frame(params (string Item, long? Days)[] rows) => DataFrame.FromColumns(
        new Series("Item", rows.Select(r => r.Item).ToArray()),
        new Series("Days", rows.Select(r => r.Days).ToArray()),
        new Series("CalcDate", rows.Select(_ => (DateOnly?)new DateOnly(2025, 7, 18)).ToArray()));

    private void Update(DateTime at, params (string Item, long? Days)[] rows)
    {
        using DataFrame incoming = Frame(rows);
        _writer.Update("T", incoming, Rules, at, "Test", "T_LOG").Dispose();
    }

    private string[] Show(string sql)
    {
        using DataFrame rows = _database.Query(sql);
        return [.. Enumerable.Range(0, (int)rows.Height).Select(r => string.Join("|", rows.Columns.Select(c => rows[c][r] ?? "null")))];
    }

    private string[] Table() => Show("SELECT Item, Days, Note, CalcDate::VARCHAR FROM T ORDER BY Item");
    private string[] Log() => Show("SELECT Item, FIELD_NAME, OLD_VALUE, NEW_VALUE, CHANGE_DATE::VARCHAR, CHANGE_REASON FROM T_LOG ORDER BY CHANGE_DATE, Item");
    private string[] Tables() => Show("SELECT table_name FROM information_schema.tables ORDER BY 1");

    private static readonly string[] Untouched = ["a|1|kept|2025-01-01", "b|2|kept|2025-01-01", "c|null|kept|2025-01-01"];

    [Fact]
    public void A_replacement_puts_the_rows_in_place_of_all_and_counts_what_differs()
    {
        using DataFrame incoming = Frame(("a", 1), ("b", 3), ("d", 4));
        TableReplacement replaced = _writer.Replace("T", incoming, Rules);

        // a only by its date (excluded): the same; b changed; c gone; d new. Note was not given: its default.
        Assert.Equal(new TableReplacement(3, 1, 1, 1), replaced);
        Assert.Equal(["a|1|by default|2025-07-18", "b|3|by default|2025-07-18", "d|4|by default|2025-07-18"], Table());
        Assert.Empty(Log());
        Assert.DoesNotContain("__qms_stage", Tables());
    }

    [Fact]
    public void Rows_are_updated_and_inserted_and_changes_logged()
    {
        Update(Morning, ("d", 4), ("a", 10), ("b", 2), ("c", 3));

        Assert.Equal(
            ["a|10|kept|2025-07-18", "b|2|kept|2025-01-01", "c|3|kept|2025-07-18", "d|4|by default|2025-07-18"],
            Table());
        Assert.Equal(
            ["a|Days|1|10|2025-07-18 09:00:00|Test", "c|Days|null|3|2025-07-18 09:00:00|Test", "d|Days|null|4|2025-07-18 09:00:00|Test"],
            Log());
        Assert.Equal(["T", "T_LOG"], Tables()); // the stage is gone
    }

    [Fact]
    public void A_second_run_writes_nothing_and_a_change_on_the_same_day_is_logged_too()
    {
        Update(Morning, ("a", 10));
        Update(Morning, ("a", 10));
        Assert.Single(Log());

        Update(Evening, ("a", null));

        Assert.Equal(["a|Days|1|10|2025-07-18 09:00:00|Test", "a|Days|10|null|2025-07-18 18:30:00.25|Test"], Log());
        Assert.Equal("a|null|kept|2025-07-18", Table()[0]);
    }

    [Fact]
    public void A_log_that_cannot_be_written_undoes_the_table()
    {
        _database.Execute("INSERT INTO T_LOG VALUES ('a', '2025-07-18 09:00:00', 'Days', NULL, '1', 'Earlier')");

        Assert.Contains("Duplicate key", Assert.ThrowsAny<Exception>(() => Update(Morning, ("a", 10), ("d", 4))).Message);

        Assert.Equal(Untouched, Table());
        Assert.Single(Log());
        Assert.Equal(["T", "T_LOG"], Tables());
        Update(Evening, ("a", 10)); // the connection is still of use
        Assert.Equal(2, Log().Length);
    }

    [Fact]
    public void Several_writes_share_a_transaction()
    {
        Assert.Throws<TimeoutException>(() => _database.InTransaction(() =>
        {
            Update(Morning, ("a", 10));
            Update(Evening, ("a", 11), ("d", 4));
            Assert.Equal(4, Table().Length);
            throw new TimeoutException();
        }));
        Assert.Equal(Untouched, Table());
        Assert.Empty(Log());

        _database.InTransaction(() =>
        {
            Update(Morning, ("a", 10), ("d", 4));
            Update(Evening, ("a", 11), ("d", 5));
        });
        Assert.Equal(["a|11|kept|2025-07-18", "d|5|by default|2025-07-18"], Table().Where(r => r[0] is 'a' or 'd'));
        Assert.Equal(4, Log().Length);
    }

    [Fact]
    public void A_failure_that_was_caught_still_commits_nothing()
    {
        Assert.Throws<InvalidOperationException>(() => _database.InTransaction(() =>
        {
            Update(Morning, ("a", 10));
            try { _database.Execute("INSERT INTO T (Item) VALUES ('b')"); }
            catch (Exception e) when (e is not InvalidOperationException) { }
        }));

        Assert.Equal(Untouched, Table());
        Assert.False(_database.IsInTransaction);
    }

    [Fact]
    public void Transactions_do_not_nest()
    {
        Assert.Contains("nest", Assert.Throws<InvalidOperationException>(
            () => _database.InTransaction(() => _database.InTransaction(() => { }))).Message);
        Assert.False(_database.IsInTransaction);
    }

    [Fact]
    public void A_difference_from_another_state_is_refused()
    {
        using DataFrame existing = _database.Query("SELECT * FROM T"), incoming = Frame(("a", 10), ("b", 20));
        using TableDelta delta = TableDelta.Between(existing, incoming, Rules, Morning, "Test");
        Assert.Contains("no table was named", Assert.Throws<ArgumentException>(() => _writer.Write("T", delta)).Message);
        _database.Execute("DELETE FROM T WHERE Item = 'b'");

        Assert.Contains("2 rows of T were to change, but 1 did", Assert.Throws<InvalidOperationException>(() => _writer.Write("T", delta, "T_LOG")).Message);

        Assert.Equal([Untouched[0], Untouched[2]], Table());
        Assert.Empty(Log());
    }

    /// <summary>On a copy: a round trip through a real table and its log leaves the table as it was.</summary>
    [WarehouseFact]
    public void The_warehouse_takes_changes_and_their_reversal()
    {
        string path = Path.Combine(_folder, "warehouse.duckdb");
        SqliteImport.Run(WarehouseFactAttribute.Database, path);
        using var warehouse = new DuckDbAdbc(path);
        var writer = new TableWriter(warehouse);
        DeltaRules rules = new(["ITEMNUM", "Warehouse"], Monitored: ["DemandType", "ActivityLevel"], Excluded: ["ClassifyDate"]);
        using DataFrame original = warehouse.Query("SELECT * FROM ITEM_DEMAND_TYPE");
        using DataFrame edited = warehouse.Query("SELECT * REPLACE ('Test' AS DemandType, WeeksWithDemand + 1 AS WeeksWithDemand) FROM ITEM_DEMAND_TYPE");
        long logged = LogRows();

        using (TableDelta there = writer.Update("ITEM_DEMAND_TYPE", edited, rules, Morning, "Test", "CHANGELOG_ITEM_DEMANDTYPE"))
            Assert.Equal((0, original.Height, original.Height), (there.New.Height, there.Changed.Height, there.Log.Height));
        using (TableDelta back = writer.Update("ITEM_DEMAND_TYPE", original, rules, Evening, "Test", "CHANGELOG_ITEM_DEMANDTYPE"))
            Assert.Equal((0, original.Height, original.Height), (back.New.Height, back.Changed.Height, back.Log.Height));

        using DataFrame now = warehouse.Query("SELECT * FROM ITEM_DEMAND_TYPE");
        using DataFrame was = original.Sort(["ITEMNUM", "Warehouse"]), @is = now.Sort(["ITEMNUM", "Warehouse"]);
        Assert.True(was.Equals(@is));
        Assert.Equal(logged + 2 * original.Height, LogRows());

        long LogRows()
        {
            using DataFrame count = warehouse.Query("SELECT count(*) AS n FROM CHANGELOG_ITEM_DEMANDTYPE");
            return Convert.ToInt64(count["n"][0]);
        }
    }
}
