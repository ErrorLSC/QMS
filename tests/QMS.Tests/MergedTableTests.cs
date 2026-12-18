using Polars.CSharp;
using QMS.Core.Demand;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class MergedTableTests : IDisposable
{
    private static readonly DateOnly AsOf = new(2025, 7, 18);

    private readonly string _folder = Directory.CreateTempSubdirectory("qms-forecasts-").FullName;

    public void Dispose() => Directory.Delete(_folder, recursive: true);

    private static string[] Show(DuckDbAdbc database, string sql)
    {
        using DataFrame rows = database.Query(sql);
        return [.. Enumerable.Range(0, (int)rows.Height).Select(r => string.Join("|", rows.Columns.Select(c => rows[c][r] ?? "null")))];
    }


    [Fact]
    public void Only_what_differs_is_written()
    {
        using var database = new DuckDbAdbc(Path.Combine(_folder, "f.duckdb"));
        foreach (string sql in new[]
        {
            "CREATE TABLE DEMANDHISTORY (ITEMNUM VARCHAR, Warehouse VARCHAR, LODTE DATE, LQORD DOUBLE, SBSWKT VARCHAR)",
            "CREATE TABLE DPS (ITEMNUM_PARENT VARCHAR, ITEMNUM_CHILD VARCHAR, TYPE VARCHAR, USING_EXISTING VARCHAR)",
            "CREATE TABLE ITEM_DEMAND_TYPE (ITEMNUM VARCHAR, Warehouse VARCHAR, DemandType VARCHAR, ActivityLevel VARCHAR)",
            """
            CREATE TABLE ITEM_FORECAST (ITEMNUM VARCHAR, Warehouse VARCHAR, Forecast_monthly DOUBLE, ForecastDate DATE, ForecastModel VARCHAR,
                ForecastSeriesJSON VARCHAR, PRIMARY KEY (ITEMNUM, Warehouse))
            """,
            "INSERT INTO DEMANDHISTORY (ITEMNUM, Warehouse, LODTE, LQORD) VALUES ('a', '1', '2025-07-07', 4), ('a', '1', '2025-07-14', 4), ('b', '1', '2025-07-15', 5)",
            "INSERT INTO ITEM_DEMAND_TYPE VALUES ('a', '1', 'Steady Demand', 'Active'), ('b', '1', 'New Item', 'Active'), ('gone', '1', 'Steady Demand', 'Active')",
            """
            INSERT INTO ITEM_FORECAST VALUES ('b', '1', 0, '2025-07-01', 'cold_start', '[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]'),
                ('gone', '1', 8, '2025-07-01', 'Steady Demand', '[2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0]')
            """,
        }) database.Execute(sql);

        Assert.Equal((1, 0), ForecastTable.Update(new DuckDbStore(database), AsOf, AsPython.Forecast));
        Assert.Equal((0, 0), ForecastTable.Update(new DuckDbStore(database), AsOf.AddDays(-1), AsPython.Forecast)); // the same week: nothing but the date differs

        Assert.Equal(
            [
                "a|16|2025-07-18|Steady Demand|[4.0, 4.0, 4.0, 4.0, 4.0, 4.0, 4.0, 4.0, 4.0, 4.0, 4.0, 4.0]",
                "b|0|2025-07-01|cold_start|[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]",
                "gone|8|2025-07-01|Steady Demand|[2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0]",
            ],
            Show(database, "SELECT ITEMNUM, Forecast_monthly, ForecastDate::VARCHAR, ForecastModel, ForecastSeriesJSON FROM ITEM_FORECAST ORDER BY ITEMNUM"));
    }

    [Fact]
    public void Only_what_differs_in_the_safety_stock_is_written()
    {
        using var database = new DuckDbAdbc(Path.Combine(_folder, "s.duckdb"));
        foreach (string sql in new[]
        {
            "CREATE TABLE DEMANDHISTORY (ITEMNUM VARCHAR, Warehouse VARCHAR, LODTE DATE, LQORD DOUBLE, SBSWKT VARCHAR)",
            "CREATE TABLE DPS (ITEMNUM_PARENT VARCHAR, ITEMNUM_CHILD VARCHAR, TYPE VARCHAR, USING_EXISTING VARCHAR)",
            """
            CREATE TABLE ITEM_DEMAND_TYPE (ITEMNUM VARCHAR, Warehouse VARCHAR, DemandType VARCHAR, WeeksWithDemand BIGINT, ZeroRatio DOUBLE, CV DOUBLE,
                TrendSlope DOUBLE, SeasonalStrength DOUBLE, ActivityLevel VARCHAR, ClassifyDate DATE)
            """,
            "CREATE TABLE IIM (ITEMNUM VARCHAR, ISCST DOUBLE)",
            "CREATE TABLE IWI (ITEMNUM VARCHAR, Warehouse VARCHAR, WLEAD BIGINT, WSAFE BIGINT)",
            """
            CREATE TABLE ITEM_SAFETY (ITEMNUM VARCHAR, Warehouse VARCHAR, RecommendedServiceLevel DOUBLE, DynamicSafetyStock DOUBLE,
                FinalSafetyStock DOUBLE, SafetyCalcDate DATE, PRIMARY KEY (ITEMNUM, Warehouse))
            """,
            "INSERT INTO DEMANDHISTORY (ITEMNUM, Warehouse, LODTE, LQORD) VALUES ('a', '1', '2025-07-07', 4), ('a', '1', '2025-07-14', 6), ('b', '1', '2025-07-15', 5)",
            """
            INSERT INTO ITEM_DEMAND_TYPE VALUES ('a', '1', 'Steady Demand', 2, 0, 0.2, NULL, NULL, 'Active', '2025-07-18'),
                ('b', '1', 'New Item', 1, 0, 0, NULL, NULL, 'Active', '2025-07-18')
            """,
            "INSERT INTO IIM VALUES ('a', 10), ('b', 10)",
            "INSERT INTO IWI VALUES ('a', '1', 14, 0), ('b', '1', 14, 3)",
            "INSERT INTO ITEM_SAFETY VALUES ('b', '1', 0.9, 1, 3, '2025-07-01'), ('gone', '1', 0.9, 1, 1, '2025-07-01')",
        }) database.Execute(sql);

        Assert.Equal((1, 1), SafetyTable.Update(new DuckDbStore(database), AsOf, AsPython.Safety));
        Assert.Equal((0, 0), SafetyTable.Update(new DuckDbStore(database), AsOf.AddDays(-1), AsPython.Safety));

        // b, now new, loses its service level. a: Z of 0.8519 times the deviation of 4 and 5.9 (the cap), 1.3435, times the
        // square root of two weeks, rounded.
        Assert.Equal(
            ["a|0.8519|1.98|1.98|2025-07-18", "b|null|0|3|2025-07-18", "gone|0.9|1|1|2025-07-01"],
            Show(database, "SELECT ITEMNUM, RecommendedServiceLevel, DynamicSafetyStock, FinalSafetyStock, SafetyCalcDate::VARCHAR FROM ITEM_SAFETY ORDER BY ITEMNUM"));
    }
}
