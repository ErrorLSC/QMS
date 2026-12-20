using System.Globalization;
using System.Text.Json;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Route;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class DemandForecastTests : IDisposable
{
    private readonly string _folder = Directory.CreateTempSubdirectory("qms-forecast-").FullName;

    public void Dispose() => Directory.Delete(_folder, recursive: true);

    private static readonly DateOnly AsOf = new(2025, 7, 18);

    /// <summary>Orders of one item, the last of them in the week of <see cref="AsOf"/>, the others in the weeks before.</summary>
    private static DemandLine[] Weekly(string item, IEnumerable<double> quantities)
    {
        double[] all = [.. quantities];
        return [.. all.Index().Where(q => q.Item != 0).Select(q => new DemandLine(item, "1", AsOf.AddDays(-7 * (all.Length - 1 - q.Index)), q.Item))];
    }

    private static ItemForecast Forecast(string type, IEnumerable<double> quantities, string activity = "Active", ForecastParams? settings = null) =>
        Assert.Single(Forecast(Weekly("a", quantities), [], [new("a", "1", type, activity)], settings));

    private static ItemForecast[] Forecast(DemandLine[] lines, Replacement[] replacements, DemandKind[] kinds, ForecastParams? settings = null) =>
        [.. DemandForecast.Of(lines.AsPolarsQueryable(), replacements.AsPolarsQueryable(), kinds.AsPolarsQueryable(), AsOf, (settings ?? new()) with { MethodsByType = AsPython.Methods, HorizonWeeks = AsPython.Forecast.HorizonWeeks })]; // as Python, 12 weeks

    private static double[] Series(ItemForecast forecast) => JsonSerializer.Deserialize<double[]>(forecast.ForecastSeriesJSON)!;

    /// <summary>Python's croston_sba_forecast, step by step.</summary>
    private static double Croston(IEnumerable<double> demand, double alpha = 0.1)
    {
        List<double> sizes = [], intervals = [];
        int zeros = 0;
        foreach (double value in demand)
            if (value > 0) { sizes.Add(value); intervals.Add(zeros + 1); zeros = 0; }
            else zeros++;
        if (sizes.Count == 0) return 0;
        double size = sizes[0], interval = intervals[0];
        for (int i = 1; i < sizes.Count; i++)
        {
            size = alpha * sizes[i] + (1 - alpha) * size;
            interval = alpha * intervals[i] + (1 - alpha) * interval;
        }
        return (1 - alpha / 2) * size / interval;
    }

    /// <summary>The cap of the classification, the 95th percentile, linear between two weeks.</summary>
    private static double[] Capped(double[] weeks)
    {
        double[] sorted = [.. weeks.Order()];
        double at = 0.95 * (sorted.Length - 1), cap = sorted[(int)at] + (at - (int)at) * (sorted[Math.Min((int)at + 1, sorted.Length - 1)] - sorted[(int)at]);
        return [.. weeks.Select(w => Math.Min(w, cap))];
    }

    public static TheoryData<double[]> Intermittent => new()
    {
        { [0, 0, 3, 0, 0, 0, 5, 0, 2, 0, 0, 0, 0, 7, 0, 0, 1, 0, 0, 0] },
        { [4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 6, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0] },
        { [.. Enumerable.Range(0, 60).Select(i => i % 7 == 2 ? 1.0 + i % 5 : 0)] },
    };

    [Theory]
    [MemberData(nameof(Intermittent))]
    public void Croston_summed_at_once_is_Croston_step_by_step(double[] weeks)
    {
        ItemForecast found = Forecast("Intermittent Demand", weeks);

        double expected = Croston(Capped([.. weeks.SkipWhile(w => w == 0)])); // an item's weeks start with its first order
        Assert.Equal("Intermittent Demand", found.ForecastModel);
        Assert.All(Series(found), value => Assert.Equal(Math.Round(expected, 2), value));
        Assert.Equal(Math.Round(4 * expected, 2), found.Forecast_monthly, 1e-9);
    }

    [Fact]
    public void Tsb_lets_the_forecast_fall_through_weeks_without_demand()
    {
        // 10, 0, 10, then four weeks without: the probability starts at 1, falls by a tenth each week, and rises a tenth of
        // the way to 1 in the week of the second demand. The size is 10 throughout.
        double probability = Math.Pow(0.9, 4) * (Math.Pow(0.9, 2) * 1 + 0.1);
        double[] tsb = Series(Forecast(DemandForecast.Tsb, [10, 0, 10, 0, 0, 0, 0]));

        Assert.Equal(Math.Round(10 * probability, 2), tsb[0]); // the series in cents
        // Croston waits for the next demand: 10 every 2 weeks, whatever came since.
        Assert.True(Series(Forecast("Intermittent Demand", [10, 0, 10, 0, 0, 0, 0]))[0] > 10 * probability);
    }

    [Fact]
    public void Intermittent_demand_capped_to_nothing_is_a_whole_zero()
    {
        ItemForecast found = Forecast("Intermittent Demand", [10, .. Enumerable.Repeat(0.0, 39)]);

        Assert.Equal(("Intermittent Demand", "[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]", 0.0), (found.ForecastModel, found.ForecastSeriesJSON, found.Forecast_monthly));
    }

    [Fact]
    public void Steady_demand_is_the_quantile_of_the_weight()
    {
        // Weights 0.729, 0.81, 0.9, 1 of 3.439: up to 2 they hold (0.81 + 1) / 3.439 = 0.53, up to 5 0.74. The cap is 7.55.
        ItemForecast found = Forecast("Steady Demand", [5, 1, 8, 2]);

        Assert.Equal(("Steady Demand", "[5.0, 5.0, 5.0, 5.0, 5.0, 5.0, 5.0, 5.0, 5.0, 5.0, 5.0, 5.0]", 20.0), (found.ForecastModel, found.ForecastSeriesJSON, found.Forecast_monthly));
        Assert.Equal("[2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0]", Forecast("Steady Demand", [5, 1, 8, 2], settings: new() { SteadyQuantile = 0.5 }).ForecastSeriesJSON);
    }

    [Fact]
    public void By_default_steady_demand_is_the_weighted_mean()
    {
        // As the backtest found cheaper to cover; the others keep their own. Capped at 7.55: (5 × 0.729 + 1 × 0.81 + 7.55 × 0.9 + 2) / 3.439.
        ItemForecast[] found = [.. DemandForecast.Of(
            Weekly("a", [5, 1, 8, 2]).Concat(Weekly("b", [5, 1, 8, 2])).AsPolarsQueryable(), Array.Empty<Replacement>().AsPolarsQueryable(),
            new DemandKind[] { new("a", "1", "Steady Demand", "Active"), new("b", "1", "Burst Demand", "Active"), new("c", "1", "Trended Demand", "Active") }
                .AsPolarsQueryable(), AsOf).OrderBy(f => f.ITEMNUM)];

        Assert.Equal((DemandForecast.WeightedMean, "Burst Demand"), (found[0].ForecastModel, found[1].ForecastModel));
        Assert.Equal(DemandForecast.WeightedMean, Assert.Single(DemandForecast.Of(Weekly("c", [5, 1, 8, 2]).AsPolarsQueryable(), Array.Empty<Replacement>().AsPolarsQueryable(),
            new[] { new DemandKind("c", "1", "Trended Demand", "Active") }.AsPolarsQueryable(), AsOf).ToList()).ForecastModel); // trended too
        Assert.Equal(Math.Round((5 * 0.729 + 0.81 + 7.55 * 0.9 + 2) / 3.439 * 100) / 100, JsonSerializer.Deserialize<double[]>(found[0].ForecastSeriesJSON)![0]);
    }

    [Fact]
    public void Burst_demand_is_its_ninetieth_percentile()
    {
        double[] weeks = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 100];

        // Capped at 55, the 90th percentile of 1..10 and 55 is 10.
        Assert.Equal("[10.0, 10.0, 10.0, 10.0, 10.0, 10.0, 10.0, 10.0, 10.0, 10.0, 10.0, 10.0]", Forecast("Burst Demand", weeks).ForecastSeriesJSON);
    }

    [Fact]
    public void Trended_demand_carries_its_line_on()
    {
        double[] series = Series(Forecast("Trended Demand", [.. Enumerable.Range(0, 20).Select(i => 10.0 + 2 * i)]));

        // The last week, 48, is capped to 47.1 and takes the line a little down. As Python with sklearn.
        Assert.Equal([49.62, 51.59, 53.57, 55.54, 57.51, 59.48, 61.46, 63.43, 65.4, 67.38, 69.35, 71.32], series);
    }

    [Fact]
    public void A_falling_line_stops_at_zero()
    {
        double[] series = Series(Forecast("Trended Demand", [.. Enumerable.Range(0, 20).Select(i => 60.0 - 2 * i)], settings: new() { CapQuantile = 1 }));

        // The line reaches 22 in its last week, 0 eleven weeks on and -2 in the twelfth.
        Assert.Equal([20, 18, 16, 14, 12, 10, 8, 6, 4, 2, 0, 0], series);
    }

    [Fact]
    public void Seasonal_demand_is_shaped_by_the_week_of_the_year()
    {
        // Two years of weeks, 10 in ISO week 30 (the week after AsOf's), 1 in the others.
        DateOnly last = AsOf.AddDays(-4); // Monday, ISO week 29
        double[] weeks = [.. Enumerable.Range(0, 104).Select(i => ISOWeek.GetWeekOfYear(last.AddDays(-7 * (103 - i)).ToDateTime(TimeOnly.MinValue)) == 30 ? 10.0 : 1)];

        double[] series = Series(Forecast("Seasonal Demand", weeks, settings: new() { CapQuantile = 1 }));

        // Week 30 against the mean of the 52 weeks of the year, times the last 12 weeks' 1. As Python with pandas.
        Assert.Equal([8.52, .. Enumerable.Repeat(0.85, 11)], series);
    }

    [Fact]
    public void Week_53_counts_for_the_shape_but_has_none_of_its_own()
    {
        // Five years of weeks, 2020's week 53 among them: 10 in ISO weeks 31 and 53, 1 in the others.
        DateOnly last = AsOf.AddDays(-4);
        double[] weeks = [.. Enumerable.Range(0, 260).Select(i => ISOWeek.GetWeekOfYear(last.AddDays(-7 * (259 - i)).ToDateTime(TimeOnly.MinValue)) is 31 or 53 ? 10.0 : 1)];

        double[] series = Series(Forecast("Seasonal Demand", weeks, settings: new() { CapQuantile = 1 }));

        // Week 31 against the mean of 53 weeks of the year, (10 + 10 + 51) / 53. As Python with pandas.
        Assert.Equal([0.75, 7.46, .. Enumerable.Repeat(0.75, 10)], series);
    }

    [Fact]
    public void Any_other_type_is_the_weighted_mean()
    {
        // Weights 0.9 and 1.
        Assert.Equal(Math.Round((0.9 * 2 + 4) / 1.9, 2), Series(Forecast("Stock Only", [2, 4], settings: new() { CapQuantile = 1 }))[0]);
    }

    [Fact]
    public void Single_new_dormant_and_inactive_items_start_cold_and_moved_demand_is_empty()
    {
        DemandLine[] lines = [.. Weekly("single", [1, 1, 1]), .. Weekly("new", [1, 1, 1]), .. Weekly("dormant", [1, 1, 1]), .. Weekly("inactive", [1, 1, 1]), .. Weekly("moved", [1, 1, 1]), .. Weekly("next", [1, 1, 1])];
        DemandKind[] kinds =
        [
            new("dormant", "1", "Intermittent Demand", "Dormant"), new("inactive", "1", "Intermittent Demand", "Inactive"),
            new("moved", "1", "Replaced", "Dormant"), new("new", "1", "New Item", "Active"), new("next", "1", "Steady Demand", "Active"),
            new("single", "1", "Single Demand", "Active"), new("unordered", "1", "Steady Demand", "Active"),
        ];

        ItemForecast[] found = Forecast(lines, [new("moved", "next", "1", "Y")], kinds);

        Assert.Equal(
            ["dormant cold_start", "inactive cold_start", "moved empty", "new cold_start", "next Steady Demand", "single cold_start"],
            found.Select(f => $"{f.ITEMNUM} {f.ForecastModel}"));
        Assert.All(found.Where(f => f.ITEMNUM != "next"), f => Assert.Equal(("[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]", 0.0, AsOf), (f.ForecastSeriesJSON, f.Forecast_monthly, f.ForecastDate)));
    }

    /// <summary>The columns Python kept.</summary>
    private sealed record StoredForecast(string ITEMNUM, string Warehouse, double Forecast_monthly, DateOnly ForecastDate, string ForecastModel, string ForecastSeriesJSON);

    /// <summary>
    /// The rows the Python version stored, computed again from the orders as it dated them and from the classification it
    /// stored: every row of an item with orders, whenever it was last written. Steady demand was drawn at random, so its
    /// forecast may differ a little.
    /// </summary>
    [WarehouseFact]
    public void The_stored_forecast_comes_out_again()
    {
        DateOnly asOf = new(2025, 7, 18);
        using DataFrame history = Warehouse.Table("DEMANDHISTORY"), types = Warehouse.Table("ITEM_DEMAND_TYPE"), forecast = Warehouse.Table("ITEM_FORECAST");
        using DataFrame lines = PythonWeeks.Redate(history, asOf), replacements = Warehouse.Table("DPS");
        using DataFrame kinds = types.Select("ITEMNUM", "Warehouse", "DemandType", "ActivityLevel");
        using DataFrame stored = forecast.Sort(["ITEMNUM", "Warehouse"]);

        IQueryable<ItemForecast> query = DemandForecast.Of(lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(), kinds.AsQueryable<DemandKind>(), asOf, AsPython.Forecast);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        Dictionary<(string, string), ItemForecast> computed = query.ToList().ToDictionary(f => (f.ITEMNUM, f.Warehouse));
        List<ItemForecast> expected = [.. stored.AsQueryable<StoredForecast>().ToList()
            .Select(s => new ItemForecast(s.ITEMNUM, s.Warehouse, s.Forecast_monthly, s.ForecastDate, s.ForecastModel, s.ForecastSeriesJSON))];

        // Rows are never deleted: 55 are of items whose orders are gone since. They stay as they are.
        Assert.Equal(55, expected.Count(e => !computed.ContainsKey((e.ITEMNUM, e.Warehouse))));
        var differing = expected.Where(e => e.ForecastModel != "Steady Demand")
            .Where(e => computed.TryGetValue((e.ITEMNUM, e.Warehouse), out ItemForecast? c) && c with { ForecastDate = e.ForecastDate } != e)
            .Select(e => (Stored: e, Computed: computed.GetValueOrDefault((e.ITEMNUM, e.Warehouse))))
            .ToList();
        Assert.Equal(6194 - 10, expected.Count(e => e.ForecastModel != "Steady Demand"));
        Assert.True(differing.Count == 0, $"{differing.Count} differ:\n" + string.Join("\n", differing.Take(30).Select(d => $"{d.Stored}\n  {d.Computed}")));

        // Python's draws land on either side where the weight reaches 0.6 close to a step: two of ten here, 0.596 and 0.607.
        var steady = expected.Where(e => e.ForecastModel == "Steady Demand").Select(e => (Stored: Series(e)[0], Computed: Series(computed[(e.ITEMNUM, e.Warehouse)])[0])).ToList();
        Assert.Equal((10, 8), (steady.Count, steady.Count(s => s.Stored == s.Computed)));
        Assert.All(steady, s => Assert.InRange(s.Computed - s.Stored, -1, 1));
    }

    [Fact]
    public void By_item_the_steps_come_in_order_a_missing_quantity_0()
    {
        ForecastWeek[] weeks =
        [
            new("b", "1", "Steady Demand", 2, 4), new("a", "1", "Steady Demand", 3, 3), new("a", "1", "Steady Demand", 1, 1),
            new("b", "1", "Steady Demand", 1, null), new("a", "1", "Steady Demand", 2, 2), new("a", "2", "Steady Demand", 1, 9),
        ];

        ILookup<ItemPlace, double> byItem = DemandForecast.ByItem(weeks.AsPolarsQueryable());

        Assert.Equal(3, byItem.Count);
        Assert.Equal([1.0, 2, 3], byItem[new("a", "1")]);
        Assert.Equal([0.0, 4], byItem[new("b", "1")]);
        Assert.Equal([9.0], byItem[new("a", "2")]);
        // An item without a forecast has an empty one.
        Assert.Empty(byItem[new("c", "1")]);
    }
}
