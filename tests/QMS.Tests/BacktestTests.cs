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
    public void An_item_without_a_lead_time_is_measured_over_a_week_and_its_stock_is_not_judged()
    {
        DemandLine[] lines = [.. Enumerable.Range(0, 20).SelectMany(ago => new[] { "none", "null", "a" }.Select(i => new DemandLine(i, "1", Monday.AddDays(-7 * ago), 5 + ago % 3)))];

        List<BacktestRow> rows = Measure(lines, [], [new("null", "1", null, 0), new("a", "1", 7, 0)], [Steady("a"), Steady("none"), Steady("null")]);

        Assert.Equal([("a", 1L, true), ("none", 1L, false), ("null", 1L, false)], rows.Select(r => (r.ITEMNUM, r.LeadWeeks, r.ServiceLevel != null)));
        Assert.Equal(1, Backtest.Summary(rows.AsPolarsQueryable()).Single(s => s.Group == "All").Stocked);
    }

    [Fact]
    public void Every_history_is_measured_against_the_demand_by_the_day_wanted_and_what_was_on_order_at_the_cut_is_known()
    {
        // 5 a week up to the cut, a lead time of two weeks (Monday 30 June to Sunday 13 July).
        DemandLine[] history = [.. Enumerable.Range(0, 20).Select(ago => new DemandLine("a", "1", Monday.AddDays(-7 * ago + 2), 5))];
        OrderLine[] orders =
        [
            .. history.Select(l => new OrderLine(l.ITEMNUM, l.Warehouse, l.Date, l.Date, l.LQORD)),
            new("a", "1", Monday.AddDays(-3), Monday.AddDays(8), 7), // ordered before the cut, wanted in the lead time: known
            new("a", "1", Monday.AddDays(9), Monday.AddDays(10), 11), // ordered and wanted in the lead time
            new("a", "1", Monday.AddDays(1), Monday.AddDays(30), 100), // wanted after it
        ];
        BacktestData data = new(
            history.AsPolarsQueryable(), Array.Empty<Replacement>().AsPolarsQueryable(), Array.Empty<ItemMaster>().AsPolarsQueryable(),
            Array.Empty<ItemCost>().AsPolarsQueryable(), new[] { new WarehouseItem("a", "1", 14, 0) }.AsPolarsQueryable(), Orders: orders.AsPolarsQueryable());

        IQueryable<BacktestRow> query = Backtest.At(data, new[] { Steady("a") }.AsPolarsQueryable(), Cut, End);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        BacktestRow row = Assert.Single(query.ToList());

        Assert.Equal((10.0, 10.0, 18.0, 7.0), (row.Forecast, row.Naive, row.Actual, row.Known));
        IQueryable<BacktestCut> cuts = Backtest.ByCut(new[] { row }.AsPolarsQueryable());
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", cuts.Explain());
        BacktestCut at = Assert.Single(cuts.ToList());
        Assert.Equal((Cut, 1L, 18.0, 8 / 18.0, 8 / 18.0, 7 / 18.0), (at.Cut, at.Rows, at.Actual, at.Wape, at.NaiveWape, at.Known));

        // Consumed by the orders known at the cut: 7 takes week 1's 5 (2 over); 100, wanted in week 4, takes weeks 4, 3 and 2
        // back. Planned over the lead time: the net forecast, nothing, and the known order wanted in it.
        BacktestRow consumed = Assert.Single(Backtest.At(data, new[] { Steady("a") }.AsPolarsQueryable(), Cut, End, new() { ConsumeForecast = true }).ToList());
        Assert.Equal((7.0, 18.0, 7.0, false), (consumed.Forecast, consumed.Actual, consumed.Known, consumed.Covered));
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

        BacktestRow own = Assert.Single(Backtest.At(data, classes, Cut, End, new() { Forecast = AsPython.Forecast }).ToList());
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
        // The real warehouse's tables, read as the CLI's backtest reads them.
        using RawTables raw = new();
        using Sources source = new(raw);
        BacktestData data = new(source.Lines(), source.Replacements(), source.ItemMasters(), source.Costs(), source.WarehouseItems());

        using DataFrame rows = Backtest.Run(data, [new(2025, 1, 19), new(2025, 5, 11)], End);
        IQueryable<BacktestRow> measured = rows.AsQueryable<BacktestRow>();
        Assert.Equal([(new DateOnly(2025, 1, 19), 5099L), (new DateOnly(2025, 5, 11), 4891L)], Backtest.ByCut(measured).ToList().Select(c => (c.Cut, c.Rows)));

        // The actual demand of the first cut's items over one week, straight from the orders.
        List<DemandLine> ordered = source.Lines().ToList();
        List<BacktestRow> oneWeek = [.. measured.Where(r => r.Cut == new DateOnly(2025, 1, 19) && r.LeadWeeks == 1).ToList()];
        HashSet<(string, string)> keys = [.. oneWeek.Select(r => (r.ITEMNUM, r.Warehouse))];
        double straight = ordered.Where(l => l.Date >= new DateOnly(2025, 1, 20) && l.Date <= new DateOnly(2025, 1, 26) && keys.Contains((l.ITEMNUM, l.Warehouse))).Sum(l => l.LQORD);
        Assert.True(oneWeek.Count > 0);
        Assert.Equal(straight, oneWeek.Sum(r => r.Actual), 6);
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

    [Fact]
    public void A_scale_of_the_safety_stock_is_the_least_that_covers_as_often_as_aimed()
    {
        // Four items aiming at 0.75: forecast 10 and stock 10; demand 10, 14, 18 and 30.
        BacktestRow Row(string item, double actual) => new(Cut, item, "1", "Steady Demand", "Active", 1, 10, 10, actual, 0, 0.75, 10, actual <= 20);
        IQueryable<BacktestRow> rows = new[] { Row("a", 10), Row("b", 14), Row("c", 18), Row("d", 30) }.AsPolarsQueryable();

        Assert.Equal(0.8, Backtest.ScaleFor(rows)); // 18 within 10 + 8
        Assert.Equal(0.4, Backtest.ScaleFor(rows, 0.5));
        Assert.Null(Backtest.ScaleFor(rows, 1, most: 1.5));
        IQueryable<BacktestRow> scaled = Backtest.Scaled(rows, 0.8);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", scaled.Explain());
        Assert.Equal([true, true, true, false], scaled.ToList().Select(r => r.Covered));

        // Or the forecast: 0.8 × 10 + 10 covers 18 too.
        Assert.Equal(0.8, Backtest.ScaleFor(rows, forecast: true));
        IQueryable<BacktestRow> byForecast = Backtest.Scaled(rows, 0.8, forecast: true);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", byForecast.Explain());
        Assert.Equal([(8.0, 10.0, true), (8, 10, true), (8, 10, true), (8, 10, false)], byForecast.ToList().Select(r => (r.Forecast, r.SafetyStock, r.Covered)));
    }

    [Fact]
    public void A_learnt_safety_stock_is_the_quantile_less_the_forecast()
    {
        // Twenty items ordered 6 a week for 30 weeks, then 6 each; one week's lead time.
        DemandLine[] lines =
        [
            .. Enumerable.Range(0, 20).SelectMany(i => Enumerable.Range(0, 30).Select(ago => new DemandLine($"i{i}", "1", Monday.AddDays(-7 * ago), 4 + (i + ago) % 5))),
            .. Enumerable.Range(0, 20).Select(i => new DemandLine($"i{i}", "1", Monday.AddDays(7), 6)),
        ];
        BacktestData data = new(
            lines.AsPolarsQueryable(), Array.Empty<Replacement>().AsPolarsQueryable(), Array.Empty<ItemMaster>().AsPolarsQueryable(),
            Enumerable.Range(0, 20).Select(i => new ItemCost($"i{i}", 10)).AsPolarsQueryable(),
            Enumerable.Range(0, 20).Select(i => new WarehouseItem($"i{i}", "1", 7, 0)).AsPolarsQueryable());
        IQueryable<DemandClass> classes = Enumerable.Range(0, 20).Select(i => Steady($"i{i}")).AsPolarsQueryable();
        LeadQuantile[] quantiles = [.. Enumerable.Range(0, 20).Select(i => new LeadQuantile($"i{i}", "1", 1, 0.9, i == 0 ? 1 : 9))];
        BacktestSettings learnt = new() { LearntSafety = new() };

        IQueryable<BacktestRow> query = Backtest.At(data, classes, Cut, End, learnt, quantiles: quantiles.AsPolarsQueryable());
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        List<BacktestRow> rows = query.ToList();

        BacktestRow first = rows.Single(r => r.ITEMNUM == "i0"), other = rows.Single(r => r.ITEMNUM == "i1");
        Assert.Equal(0, first.SafetyStock); // the quantile under the forecast: none
        Assert.Equal(9 - other.Forecast, other.SafetyStock, 9);
        Assert.Throws<ArgumentException>(() => Backtest.At(data, classes, Cut, End, learnt)); // no quantiles given
        using DataFrame run = Backtest.Run(data, [Cut], End, learnt); // the forest trained at the cut
        Assert.Equal(20, run.Height);
    }

    [Fact]
    public void The_lead_time_at_a_cut_is_what_its_first_change_after_it_changed()
    {
        WarehouseItem[] today = [new("a", "1", 24, 5), new("b", "1", 10, null), new("c", "1", 14, null)];
        LeadTimeChange[] changes =
        [
            // Out of order, as a log read from the lake may be: 31 -> 30 -> 24 for a.
            new("a", "1", new(2025, 6, 29, 0, 0, 0), 30), new("c", "1", new(2025, 6, 2, 9, 30, 0), null), // c not set until 2 June
            new("a", "1", new(2025, 5, 22, 0, 0, 0), 31),
        ];
        BacktestData data = new(
            Array.Empty<DemandLine>().AsPolarsQueryable(), Array.Empty<Replacement>().AsPolarsQueryable(), Array.Empty<ItemMaster>().AsPolarsQueryable(),
            Array.Empty<ItemCost>().AsPolarsQueryable(), today.AsPolarsQueryable(), changes.AsPolarsQueryable());

        string[] At(DateOnly cut)
        {
            IQueryable<WarehouseItem> query = data.WarehouseItemsAt(cut);
            Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
            return [.. query.ToList().OrderBy(w => w.ITEMNUM).Select(w => $"{w.ITEMNUM} {w.WLEAD} {w.WSAFE}")];
        }

        Assert.Equal(["a 31 5", "b 10 ", "c  "], At(new(2025, 5, 18)));
        Assert.Equal(["a 30 5", "b 10 ", "c 14 "], At(new(2025, 6, 8)));
        // A change on the cut's own day was made by its end.
        Assert.Equal(["a 24 5", "b 10 ", "c 14 "], At(new(2025, 6, 29)));
        Assert.Equal(["a 24 5", "b 10 ", "c 14 "], At(new(2025, 7, 13)));
        // Without the log, today's.
        Assert.Equal([24L, 10, 14], (data with { LeadTimeChanges = null }).WarehouseItemsAt(new(2025, 5, 18)).ToList().OrderBy(w => w.ITEMNUM).Select(w => w.WLEAD!.Value));
    }
}
