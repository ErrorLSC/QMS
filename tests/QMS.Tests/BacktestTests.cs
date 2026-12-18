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
    public void Another_method_can_forecast_a_type_and_the_row_keeps_its_own()
    {
        // 0 and 10 by turns over 20 weeks, the cut's 10: Steady takes 10, where 0.6 of the weight lies; the weighted mean less.
        DemandLine[] lines = [.. Enumerable.Range(0, 20).Where(ago => ago % 2 == 0).Select(ago => new DemandLine("a", "1", Monday.AddDays(-7 * ago), 10))];
        double mean = Enumerable.Range(0, 19).Sum(ago => (ago % 2 == 0 ? 10 : 0) * Math.Pow(0.9, ago)) / Enumerable.Range(0, 19).Sum(ago => Math.Pow(0.9, ago)); // from the first order, 18 weeks ago
        BacktestData data = new(
            lines.AsPolarsQueryable(), Array.Empty<Replacement>().AsPolarsQueryable(), Array.Empty<ItemMaster>().AsPolarsQueryable(),
            Array.Empty<ItemCost>().AsPolarsQueryable(), new[] { new WarehouseItem("a", "1", 7, 0) }.AsPolarsQueryable());
        IQueryable<DemandClass> classes = new[] { Steady("a") }.AsPolarsQueryable();

        BacktestRow own = Assert.Single(Backtest.At(data, classes, Cut, End).ToList());
        BacktestRow mapped = Assert.Single(Backtest.At(data, classes, Cut, End, new() { MethodsByType = new Dictionary<string, string> { ["Steady Demand"] = "Weighted Mean" } }).ToList());

        Assert.Equal((10.0, "Steady Demand"), (own.Forecast, own.DemandType));
        Assert.Equal(mean, mapped.Forecast, 9);
        Assert.Equal("Steady Demand", mapped.DemandType);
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
            using DataFrame lines = warehouse.Query(DemandHistory.Lines);
            using DataFrame replacements = warehouse.Query("SELECT ITEMNUM_PARENT, ITEMNUM_CHILD, TYPE, USING_EXISTING FROM DPS");
            using DataFrame items = warehouse.Query("SELECT ITEMNUM, RPFLAG FROM IIM"), costs = warehouse.Query("SELECT ITEMNUM, ISCST FROM IIM");
            using DataFrame warehouseItems = warehouse.Query("SELECT ITEMNUM, Warehouse, WLEAD, WSAFE FROM IWI");
            BacktestData data = new(
                lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(), items.AsQueryable<ItemMaster>(), costs.AsQueryable<ItemCost>(),
                warehouseItems.AsQueryable<WarehouseItem>());

            using DataFrame rows = Backtest.Run(data, [new(2025, 1, 19), new(2025, 5, 11)], End);
            IQueryable<BacktestRow> measured = rows.AsQueryable<BacktestRow>();
            Assert.Equal([(new DateOnly(2025, 1, 19), 5030L), (new DateOnly(2025, 5, 11), 4832L)], Backtest.PerCut(measured));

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

    [Fact]
    public void The_learnt_forecast_is_trained_at_each_cut_and_measured_like_the_others()
    {
        // Twenty items, 4 to 8 a week (6 on average) for 30 weeks up to the cut, a lead time of one week; then 6 each.
        DemandLine[] lines =
        [
            .. Enumerable.Range(0, 20).SelectMany(i => Enumerable.Range(0, 30).Select(ago => new DemandLine($"i{i}", "1", Monday.AddDays(-7 * ago), 4 + (i + ago) % 5))),
            .. Enumerable.Range(0, 20).Select(i => new DemandLine($"i{i}", "1", Monday.AddDays(7), 6)),
        ];
        BacktestData data = new(
            lines.AsPolarsQueryable(), Array.Empty<Replacement>().AsPolarsQueryable(), Array.Empty<ItemMaster>().AsPolarsQueryable(),
            Array.Empty<ItemCost>().AsPolarsQueryable(), Enumerable.Range(0, 20).Select(i => new WarehouseItem($"i{i}", "1", 7, 0)).AsPolarsQueryable());
        BacktestSettings learnt = new() { ForecastMethod = MlForecast.Method };

        using DataFrame rows = Backtest.Run(data, [Cut], End, learnt);
        List<BacktestRow> measured = rows.AsQueryable<BacktestRow>().ToList();

        Assert.Equal(20, measured.Count);
        Assert.All(measured, r => Assert.InRange(r.Forecast, 4, 8));
        Assert.Throws<ArgumentException>(() => Backtest.At(data, Array.Empty<DemandClass>().AsPolarsQueryable(), Cut, End, learnt)); // no learnt forecast given
    }

    [Fact]
    public void Cold_starts_can_stay_zero_whatever_the_method()
    {
        DemandLine[] lines = [.. Enumerable.Range(0, 20).Select(ago => new DemandLine("a", "1", Monday.AddDays(-7 * ago), 5))];
        BacktestData data = new(
            lines.AsPolarsQueryable(), Array.Empty<Replacement>().AsPolarsQueryable(), Array.Empty<ItemMaster>().AsPolarsQueryable(),
            Array.Empty<ItemCost>().AsPolarsQueryable(), new[] { new WarehouseItem("a", "1", 7, 0) }.AsPolarsQueryable());
        IQueryable<DemandClass> dormant = new[] { Steady("a") with { ActivityLevel = "Dormant" } }.AsPolarsQueryable();

        BacktestRow all = Assert.Single(Backtest.At(data, dormant, Cut, End, new() { ForecastMethod = "Weighted Mean" }).ToList());
        IQueryable<BacktestRow> query = Backtest.At(data, dormant, Cut, End, new() { ForecastMethod = "Weighted Mean", ColdStartZero = true });
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());

        Assert.Equal(5.0, all.Forecast, 9);
        Assert.Equal(0.0, Assert.Single(query.ToList()).Forecast);
    }
}
