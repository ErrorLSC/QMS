using Polars.CSharp;
using QMS.Core.Changes;
using QMS.Core.Demand;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class DemandTypeTableTests : IDisposable
{
    private static readonly DateOnly AsOf = new(2025, 7, 18);
    private static readonly DateTime Morning = new(2026, 12, 13, 9, 30, 0);

    private readonly string _folder = Directory.CreateTempSubdirectory("qms-types-").FullName;

    public void Dispose() => Directory.Delete(_folder, recursive: true);

    private static string[] Show(DuckDbAdbc database, string sql)
    {
        using DataFrame rows = database.Query(sql);
        return [.. Enumerable.Range(0, (int)rows.Height).Select(r => string.Join("|", rows.Columns.Select(c => rows[c][r] ?? "null")))];
    }

    private static (long New, long Changed, long Logged) Update(DuckDbAdbc database, DateOnly asOf, DateTime at)
    {
        using TableDelta delta = DemandTypeTable.Update(new DuckDbStore(database), asOf, at);
        return (delta.New.Height, delta.Changed.Height, delta.Log.Height);
    }

    [Fact]
    public void Only_what_differs_is_written_and_logged()
    {
        using var database = new DuckDbAdbc(Path.Combine(_folder, "t.duckdb"));
        foreach (string sql in new[]
        {
            "CREATE TABLE DEMANDHISTORY (ITEMNUM VARCHAR, Warehouse VARCHAR, LODTE DATE, LQORD DOUBLE, SBSWKT VARCHAR)",
            "CREATE TABLE DPS (ITEMNUM_PARENT VARCHAR, ITEMNUM_CHILD VARCHAR, TYPE VARCHAR, USING_EXISTING VARCHAR)",
            "CREATE TABLE IIM (ITEMNUM VARCHAR, RPFLAG VARCHAR)",
            """
            CREATE TABLE ITEM_DEMAND_TYPE (ITEMNUM VARCHAR, Warehouse VARCHAR, DemandType VARCHAR, WeeksWithDemand BIGINT, ZeroRatio DOUBLE, CV DOUBLE,
                TrendSlope DOUBLE, SeasonalStrength DOUBLE, ActivityLevel VARCHAR, ClassifyDate DATE, PRIMARY KEY (ITEMNUM, Warehouse))
            """,
            """
            CREATE TABLE CHANGELOG_ITEM_DEMANDTYPE (ITEMNUM VARCHAR, Warehouse VARCHAR, FIELD_NAME VARCHAR, OLD_VALUE VARCHAR, NEW_VALUE VARCHAR,
                CHANGE_DATE TIMESTAMP, CHANGE_REASON VARCHAR, PRIMARY KEY (ITEMNUM, Warehouse, FIELD_NAME, CHANGE_DATE))
            """,
            "INSERT INTO DEMANDHISTORY (ITEMNUM, Warehouse, LODTE, LQORD) VALUES ('a', '1', '2025-07-14', 5), ('b', '1', '2025-07-15', 5), ('later', '1', '2025-07-19', 5)",
            "INSERT INTO IIM VALUES ('a', NULL), ('b', 'Y')",
            "INSERT INTO ITEM_DEMAND_TYPE VALUES ('b', '1', 'New Item', 1, 0, 0, NULL, NULL, 'Dormant', '2025-07-01'), ('gone', '1', 'Single Demand', 0, 1, NULL, NULL, NULL, 'Dormant', NULL)",
        }) database.Execute(sql);

        Assert.Equal((1, 1, 3), Update(database, AsOf, Morning));
        Assert.Equal((0, 0, 0), Update(database, AsOf.AddDays(-1), Morning.AddHours(1))); // the same week: nothing but the date differs

        Assert.Equal(
            ["a|New Item|Active|2025-07-18", "b|Replaced|Dormant|2025-07-18", "gone|Single Demand|Dormant|null"],
            Show(database, "SELECT ITEMNUM, DemandType, ActivityLevel, ClassifyDate::VARCHAR FROM ITEM_DEMAND_TYPE ORDER BY ITEMNUM"));
        Assert.Equal(
            [
                "a|ActivityLevel|null|Active|2026-12-13 09:30:00|Demand classification updated",
                "a|DemandType|null|New Item|2026-12-13 09:30:00|Demand classification updated",
                "b|DemandType|New Item|Replaced|2026-12-13 09:30:00|Demand classification updated",
            ],
            Show(database, "SELECT ITEMNUM, FIELD_NAME, OLD_VALUE, NEW_VALUE, CHANGE_DATE::VARCHAR, CHANGE_REASON FROM CHANGELOG_ITEM_DEMANDTYPE ORDER BY ITEMNUM, FIELD_NAME"));
    }

    /// <summary>
    /// What the corrections change in the stored classification: 59 types and 107 activity levels by the numbering of
    /// weeks, 9 types by trend and seasonality, 3 types and 5 levels by the kits received from assembly, which no longer
    /// count as negative demand. The metrics of these are new in every row that is not Replaced. The 9 items whose only
    /// lines were kits received are not classified and keep the rows Python stored, of the same day.
    /// </summary>
    [WarehouseFact]
    public void The_warehouse_is_updated_once()
    {
        string path = Path.Combine(_folder, "warehouse.duckdb");
        SqliteImport.Run(WarehouseFactAttribute.Database, path);
        using var warehouse = new DuckDbAdbc(path);

        Assert.Equal((0, 6078, 59 + 107 + 9 + 8), Update(warehouse, AsOf, Morning));
        Assert.Equal((0, 0, 0), Update(warehouse, AsOf, Morning.AddHours(1)));

        Assert.Equal(["6209|70"], Show(warehouse, "SELECT count(*)::BIGINT a, count(*) FILTER (ClassifyDate IS DISTINCT FROM DATE '2025-07-18')::BIGINT b FROM ITEM_DEMAND_TYPE"));
        Assert.Equal(["ActivityLevel|112", "DemandType|71"], Show(warehouse, "SELECT FIELD_NAME, count(*)::BIGINT n FROM CHANGELOG_ITEM_DEMANDTYPE WHERE CHANGE_DATE = TIMESTAMP '2026-12-13 09:30:00' GROUP BY 1 ORDER BY 1"));
    }
}
