using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class BacktestTests
{
    private static readonly DateOnly Cut = new(2025, 6, 29), End = new(2025, 7, 18); // a Sunday; a Friday, its last whole week begins 7 July
    private static readonly DateOnly Monday = new(2025, 6, 23);

    private static DemandClass Steady(string item) => new(item, "1", "Steady Demand", 20, 0, 0, null, null, "Active", Cut);

    private static List<BacktestRow> Measure(DemandLine[] lines, Replacement[] replacements, WarehouseItem[] warehouseItems, DemandClass[] classes)
    {
        BacktestData data = new(
            lines.AsPolarsQueryable(), replacements.AsPolarsQueryable(), Array.Empty<ItemMaster>().AsPolarsQueryable(),
            Array.Empty<ItemCost>().AsPolarsQueryable(), warehouseItems.AsPolarsQueryable());
        IQueryable<BacktestRow> query = Backtest.At(data, classes.AsPolarsQueryable(), Cut, End);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        return query.ToList();
    }

    [Fact]
    public void The_forecast_over_the_lead_time_is_set_against_the_weeks_after_the_cut()
    {
        // 5 a week for 20 weeks up to the cut's own; then 7, a spike of 100, and 9 after the lead time of two weeks.
        DemandLine[] lines =
        [
            .. Enumerable.Range(0, 20).Select(ago => new DemandLine("a", "1", Monday.AddDays(-7 * ago + 2), 5)),
            new("a", "1", Monday.AddDays(9), 7), new("a", "1", Monday.AddDays(15), 100), new("a", "1", Monday.AddDays(22), 9),
        ];

        BacktestRow row = Assert.Single(Measure(lines, [], [new("a", "1", 14, 0)], [Steady("a")]));

        Assert.Equal((2L, 10.0, 10.0, 107.0), (row.LeadWeeks, row.Forecast, row.Naive, row.Actual)); // the spike whole, the cut's week not
        Assert.Equal((0.0, false), (row.SafetyStock, row.Covered)); // demand alike throughout: no deviation, no stock
    }

    [Fact]
    public void A_replaced_items_demand_counts_where_it_went_at_the_cut_and_a_lead_time_beyond_the_data_is_not_measured()
    {
        DemandLine[] lines =
        [
            new("old", "1", Monday.AddDays(-30), 4), new("new", "1", Monday.AddDays(-20), 3),
            new("old", "1", Monday.AddDays(8), 6), new("new", "1", Monday.AddDays(9), 1),
            new("far", "1", Monday.AddDays(-20), 1),
        ];
        // Replaced from before the cut; and "newest", first ordered after it, does not take over yet.
        Replacement[] replacements = [new("old", "new", "1", "Y"), new("old", "newest", "1", "Y")];
        DemandLine later = new("newest", "1", Monday.AddDays(10), 50);

        List<BacktestRow> rows = Measure([.. lines, later], replacements, [new("new", "1", 7, 0), new("far", "1", 30, 0)], [Steady("new"), Steady("far")]);

        BacktestRow row = Assert.Single(rows); // far's five weeks end after the data
        Assert.Equal(("new", 7.0), (row.ITEMNUM, row.Actual));
    }

    /// <summary>
    /// Two cuts on the warehouse's data: the items measured are those classified at the cut whose lead time ends within
    /// the data, and their actual demand is that of the weeks after the cut, as the orders hold it.
    /// </summary>
    [WarehouseFact]
    public void The_warehouse_is_measured_at_its_cuts()
    {
        string folder = Directory.CreateTempSubdirectory("qms-backtest-").FullName;
        try
        {
            string path = Path.Combine(folder, "warehouse.duckdb");
            SqliteImport.Run(WarehouseFactAttribute.Database, path);
            using var warehouse = new DuckDbAdbc(path);
            using DataFrame lines = warehouse.Query("SELECT ITEMNUM, Warehouse, LODTE, LQORD FROM DEMANDHISTORY");
            using DataFrame replacements = warehouse.Query("SELECT ITEMNUM_PARENT, ITEMNUM_CHILD, TYPE, USING_EXISTING FROM DPS");
            using DataFrame items = warehouse.Query("SELECT ITEMNUM, RPFLAG FROM IIM"), costs = warehouse.Query("SELECT ITEMNUM, ISCST FROM IIM");
            using DataFrame warehouseItems = warehouse.Query("SELECT ITEMNUM, Warehouse, WLEAD, WSAFE FROM IWI");
            BacktestData data = new(
                lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(), items.AsQueryable<ItemMaster>(), costs.AsQueryable<ItemCost>(),
                warehouseItems.AsQueryable<WarehouseItem>());

            using DataFrame rows = Backtest.Run(data, [new(2025, 1, 19), new(2025, 5, 11)], End);
            IQueryable<BacktestRow> measured = rows.AsQueryable<BacktestRow>();
            Assert.Equal([(new DateOnly(2025, 1, 19), 5040L), (new DateOnly(2025, 5, 11), 4840L)], Backtest.PerCut(measured));

            // The actual demand of the first cut's items over one week, straight from the orders.
            List<DemandLine> ordered = lines.AsQueryable<DemandLine>().ToList();
            List<BacktestRow> oneWeek = [.. measured.Where(r => r.Cut == new DateOnly(2025, 1, 19) && r.LeadWeeks == 1).ToList()];
            HashSet<(string, string)> keys = [.. oneWeek.Select(r => (r.ITEMNUM, r.Warehouse))];
            double straight = ordered.Where(l => l.LODTE >= new DateOnly(2025, 1, 20) && l.LODTE <= new DateOnly(2025, 1, 26) && keys.Contains((l.ITEMNUM, l.Warehouse))).Sum(l => l.LQORD);
            Assert.True(oneWeek.Count > 0);
            Assert.Equal(straight, oneWeek.Sum(r => r.Actual), 6);
        }
        finally
        {
            Directory.Delete(folder, recursive: true);
        }
    }
}
