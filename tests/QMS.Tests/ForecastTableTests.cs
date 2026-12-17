using Polars.CSharp;
using QMS.Core.Demand;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class ForecastTableTests : IDisposable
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
            "CREATE TABLE DEMANDHISTORY (ITEMNUM VARCHAR, Warehouse VARCHAR, LODTE DATE, LQORD DOUBLE)",
            "CREATE TABLE DPS (ITEMNUM_PARENT VARCHAR, ITEMNUM_CHILD VARCHAR, TYPE VARCHAR, USING_EXISTING VARCHAR)",
            "CREATE TABLE ITEM_DEMAND_TYPE (ITEMNUM VARCHAR, Warehouse VARCHAR, DemandType VARCHAR, ActivityLevel VARCHAR)",
            """
            CREATE TABLE ITEM_FORECAST (ITEMNUM VARCHAR, Warehouse VARCHAR, Forecast_monthly DOUBLE, ForecastDate DATE, ForecastModel VARCHAR,
                ForecastSeriesJSON VARCHAR, PRIMARY KEY (ITEMNUM, Warehouse))
            """,
            "INSERT INTO DEMANDHISTORY VALUES ('a', '1', '2025-07-07', 4), ('a', '1', '2025-07-14', 4), ('b', '1', '2025-07-15', 5)",
            "INSERT INTO ITEM_DEMAND_TYPE VALUES ('a', '1', 'Steady Demand', 'Active'), ('b', '1', 'New Item', 'Active'), ('gone', '1', 'Steady Demand', 'Active')",
            """
            INSERT INTO ITEM_FORECAST VALUES ('b', '1', 0, '2025-07-01', 'cold_start', '[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]'),
                ('gone', '1', 8, '2025-07-01', 'Steady Demand', '[2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0]')
            """,
        }) database.Execute(sql);

        Assert.Equal((1, 0), ForecastTable.Update(database, AsOf));
        Assert.Equal((0, 0), ForecastTable.Update(database, AsOf.AddDays(-1))); // the same week: nothing but the date differs

        Assert.Equal(
            [
                "a|16|2025-07-18|Steady Demand|[4.0, 4.0, 4.0, 4.0, 4.0, 4.0, 4.0, 4.0, 4.0, 4.0, 4.0, 4.0]",
                "b|0|2025-07-01|cold_start|[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]",
                "gone|8|2025-07-01|Steady Demand|[2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0]",
            ],
            Show(database, "SELECT ITEMNUM, Forecast_monthly, ForecastDate::VARCHAR, ForecastModel, ForecastSeriesJSON FROM ITEM_FORECAST ORDER BY ITEMNUM"));
    }
}
