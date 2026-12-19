using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class SafetyStockTests : IDisposable
{
    private readonly string _folder = Directory.CreateTempSubdirectory("qms-safety-").FullName;

    public void Dispose() => Directory.Delete(_folder, recursive: true);

    private static readonly DateOnly AsOf = new(2025, 7, 18);

    private static DemandLine[] Weekly(IEnumerable<double> quantities)
    {
        double[] all = [.. quantities];
        return [.. all.Index().Where(q => q.Item != 0).Select(q => new DemandLine("a", "1", AsOf.AddDays(-7 * (all.Length - 1 - q.Index)), q.Item))];
    }

    private static ItemSafety Safety(
        string type, double[] weeks, double? cv = 1, double? cost = 100, long? lead = 14, long? manual = 0, string activity = "Active")
    {
        DemandClass kind = new("a", "1", type, 0, 0, cv, null, null, activity, AsOf);
        WarehouseItem[] stocked = lead == null && manual == null ? [] : [new("a", "1", lead, manual)];
        return Assert.Single(SafetyStock.Of(
            Weekly(weeks).AsPolarsQueryable(), Array.Empty<Replacement>().AsPolarsQueryable(), new[] { kind }.AsPolarsQueryable(),
            new[] { new ItemCost("a", cost) }.AsPolarsQueryable(), stocked.AsPolarsQueryable(), AsOf, AsPython.Safety, AsPython.Forecast));
    }

    /// <summary>The service level from 0.85 to 0.95 by 2 × sigmoid(score) - 1.</summary>
    private static double Service(double cv, double cost, double lead) =>
        Math.Round((0.85 + 0.1 * (2 / (1 + Math.Exp(-(cv * (Math.Log(1 + lead) / Math.Log(361)) / Math.Log(1 + cost)))) - 1)) * 10_000) / 10_000;

    private static double[] Forecast(string type, double[] weeks) =>
        [.. DemandForecast.Weeks(Weekly(weeks).AsPolarsQueryable(), Array.Empty<Replacement>().AsPolarsQueryable(),
            new[] { new DemandKind("a", "1", type, "Active") }.AsPolarsQueryable(), AsOf, AsPython.Forecast).ToList().Select(w => w.Quantity ?? 0)];

    private static double Deviation(IEnumerable<double> values)
    {
        double[] all = [.. values];
        double mean = all.Average();
        return Math.Sqrt(all.Sum(v => (v - mean) * (v - mean)) / (all.Length - 1));
    }

    private static double Round(double value) => Math.Round(value * 100) / 100;

    [Theory]
    [InlineData(0.85, 1.0364333894937898)] // scipy's norm.ppf
    [InlineData(0.9, 1.2815515655446004)]
    [InlineData(0.9046, 1.3082161671632981)]
    [InlineData(0.925, 1.4395314709384563)]
    [InlineData(0.95, 1.6448536269514722)]
    [InlineData(0.99, 2.3263478740408408)]
    [InlineData(0.001, -3.090232306167813)]
    [InlineData(0.5, 0)]
    public void The_normal_quantile_is_scipys(double p, double z) => Assert.Equal(z, Normal.Quantile(p), 1e-15);

    [Fact]
    public void The_service_level_rises_with_deviation_and_lead_time_and_falls_with_cost()
    {
        double[] weeks = [5, 1, 8, 2, 4, 6, 3, 5, 7, 2];

        Assert.Equal(Service(1.5, 100, 14), Safety("Steady Demand", weeks, cv: 1.5).RecommendedServiceLevel);
        Assert.Equal(0.85, Safety("Steady Demand", weeks, lead: 0).RecommendedServiceLevel); // a score of 0
        Assert.Equal(0.85, Safety("Steady Demand", weeks, cost: null).RecommendedServiceLevel);
        Assert.Equal(0.85, Safety("Steady Demand", weeks, cost: 0).RecommendedServiceLevel);
        Assert.Equal(0.85, Safety("Steady Demand", weeks, cv: double.PositiveInfinity).RecommendedServiceLevel);
        Assert.Equal(0.85, Safety("Steady Demand", weeks, lead: null, manual: null).RecommendedServiceLevel);
    }

    [Fact]
    public void Steady_stock_follows_the_deviation_of_the_weeks_over_the_lead_time()
    {
        double[] weeks = [5, 1, 8, 2, 4, 6, 3, 5, 7, 2]; // the cap, 7.55, takes 8 down
        double z = Normal.Quantile(Service(1, 100, 20));

        // 20 days: 3 weeks.
        Assert.Equal(Round(z * Deviation(weeks.Select(w => Math.Min(w, 7.55))) * Math.Sqrt(3)), Safety("Steady Demand", weeks, lead: 20).DynamicSafetyStock);
        Assert.Equal(100, Safety("Steady Demand", weeks, manual: 100).FinalSafetyStock);
    }

    [Fact]
    public void The_formula_is_scaled_by_the_settings_and_not_by_default()
    {
        double[] weeks = [5, 1, 8, 2, 4, 6, 3, 5, 7, 2];
        DemandClass kind = new("a", "1", "Steady Demand", 0, 0, 1, null, null, "Active", AsOf);
        ItemSafety scaled = Assert.Single(SafetyStock.Of(
            Weekly(weeks).AsPolarsQueryable(), Array.Empty<Replacement>().AsPolarsQueryable(), new[] { kind }.AsPolarsQueryable(),
            new[] { new ItemCost("a", 100) }.AsPolarsQueryable(), new[] { new WarehouseItem("a", "1", 20, 0) }.AsPolarsQueryable(), AsOf, new() { Scale = 1.2 }));

        double formula = Normal.Quantile(Service(1, 100, 20)) * Deviation(weeks.Select(w => Math.Min(w, 7.55))) * Math.Sqrt(3);
        Assert.Equal(1, new SafetyParams().Scale);
        Assert.Equal(Round(Round(formula) * 1.2), scaled.DynamicSafetyStock);
    }

    [Fact]
    public void By_default_trended_stock_is_steady_stocks_formula()
    {
        // A rising line: its own formula takes the deviation from the line, steady's that of the weeks.
        double[] weeks = [1, 2, 3, 9, 5, 6, 7, 8, 9, 10];
        ItemSafety Of(SafetyParams settings)
        {
            DemandClass kind = new("a", "1", "Trended Demand", 0, 0, 1, null, null, "Active", AsOf);
            IQueryable<ItemSafety> query = SafetyStock.Of(
                Weekly(weeks).AsPolarsQueryable(), Array.Empty<Replacement>().AsPolarsQueryable(), new[] { kind }.AsPolarsQueryable(),
                new[] { new ItemCost("a", 100) }.AsPolarsQueryable(), new[] { new WarehouseItem("a", "1", 20, 0) }.AsPolarsQueryable(), AsOf, settings, AsPython.Forecast);
            Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
            return Assert.Single(query.ToList());
        }

        Assert.Equal(Safety("Steady Demand", weeks, lead: 20).DynamicSafetyStock, Of(new() { Scale = 1 }).DynamicSafetyStock);
        Assert.NotEqual(Of(new() { Scale = 1 }).DynamicSafetyStock, Of(AsPython.Safety).DynamicSafetyStock);
    }

    [Fact]
    public void By_default_intermittent_stock_counts_the_weeks_without_demand()
    {
        // Five demands almost alike in 20 weeks: their sizes hardly vary, whether a week has one does.
        double[] weeks = [4, 0, 0, 0, 4, 0, 0, 0, 5, 0, 0, 0, 4, 0, 0, 0, 4, 0, 0, 0];
        DemandClass kind = new("a", "1", "Intermittent Demand", 0, 0, 1, null, null, "Active", AsOf);
        IQueryable<ItemSafety> query = SafetyStock.Of(
            Weekly(weeks).AsPolarsQueryable(), Array.Empty<Replacement>().AsPolarsQueryable(), new[] { kind }.AsPolarsQueryable(),
            new[] { new ItemCost("a", 100) }.AsPolarsQueryable(), new[] { new WarehouseItem("a", "1", 20, 0) }.AsPolarsQueryable(), AsOf);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        ItemSafety found = Assert.Single(query.ToList());

        // The cap, 0.95 of the way through the 20 weeks, is 4 + 0.05 × (5 - 4).
        double expected = Round(Normal.Quantile(Service(1, 100, 20)) * Deviation(weeks.Select(w => Math.Min(w, 4.05))) * Math.Sqrt(3));
        Assert.Equal((expected, expected), (found.DynamicSafetyStock, found.FinalSafetyStock));
        Assert.True(found.DynamicSafetyStock > 10 * Safety("Intermittent Demand", weeks, lead: 20).DynamicSafetyStock);
    }

    [Fact]
    public void Seasonal_stock_follows_the_deviation_of_the_weeks_over_the_lead_time()
    {
        // Two years of weeks, more in some weeks of the year than in others; none above the cap.
        double[] weeks = [.. Enumerable.Range(0, 104).Select(i => 2.0 + i % 13 % 5)];
        double z = Normal.Quantile(Service(1, 100, 20));

        Assert.Equal(Round(z * Deviation(weeks) * Math.Sqrt(3)), Safety("Seasonal Demand", weeks, lead: 20).DynamicSafetyStock);
    }

    [Fact]
    public void Trended_stock_follows_the_deviation_from_the_trend_line()
    {
        double[] weeks = [.. Enumerable.Range(0, 20).Select(i => 10.0 + 2 * i + (i % 3 == 0 ? 3 : -1))];
        double[] capped = [.. weeks.Select(w => Math.Min(w, Quantile95(weeks)))];
        double[] x = [.. Enumerable.Range(0, 20).Select(i => (double)i)];
        double mx = x.Average(), my = capped.Average(), slope = x.Zip(capped).Sum(p => (p.First - mx) * (p.Second - my)) / x.Sum(v => (v - mx) * (v - mx));
        double z = Normal.Quantile(Service(1, 100, 20)), deviation = Deviation(x.Zip(capped).Select(p => p.Second - (my + slope * (p.First - mx))));

        Assert.Equal(Round(z * deviation * Math.Sqrt(3)), Safety("Trended Demand", weeks, lead: 20).DynamicSafetyStock); // 20 days: 3 weeks

        static double Quantile95(double[] values)
        {
            double[] sorted = [.. values.Order()];
            double at = 0.95 * (sorted.Length - 1);
            return sorted[(int)at] + (at - (int)at) * (sorted[(int)at + 1] - sorted[(int)at]);
        }
    }

    [Fact]
    public void Intermittent_stock_follows_the_deviation_of_the_demands_over_their_interval()
    {
        double[] weeks = [4, 0, 0, 2, 0, 6, 0, 0, 0, 3, 0, 0];
        // Croston step by step: intervals 1, 3, 2, 4 (the cap, 4.9, takes 6 down).
        double interval = 1;
        foreach (double next in new double[] { 3, 2, 4 }) interval = 0.1 * next + 0.9 * interval;
        double z = Normal.Quantile(Service(1, 100, 14)), expected = z * Deviation([4, 2, 4.9, 3]) * Math.Sqrt(2 / interval);

        ItemSafety found = Safety("Intermittent Demand", weeks);

        Assert.Equal((Round(expected), expected), (found.DynamicSafetyStock, found.FinalSafetyStock), new ToleranceComparer());
    }

    [Fact]
    public void Intermittent_demands_all_alike_take_the_deviation_of_the_weeks()
    {
        double[] weeks = [3, 0, 0, 3, 0, 0, 3, 0, 0, 3, 0, 0];
        double interval = 1;
        foreach (double next in new double[] { 3, 3, 3 }) interval = 0.1 * next + 0.9 * interval;
        double z = Normal.Quantile(Service(1, 100, 14));

        Assert.Equal(Round(z * Deviation(weeks) * Math.Sqrt(2 / interval)), Safety("Intermittent Demand", weeks).DynamicSafetyStock);
    }

    [Fact]
    public void Burst_stock_is_most_of_its_forecast_and_cold_and_other_items_keep_the_stock_set_by_hand()
    {
        double[] weeks = [5, 1, 8, 2, 4, 6, 3, 5, 7, 2];

        double burst = Round(0.8 * Forecast("Burst Demand", weeks)[0]);
        Assert.Equal((Service(1, 100, 14), burst, burst), Fields(Safety("Burst Demand", weeks, manual: 4)));
        Assert.Equal((Service(1, 100, 14), burst, 10.0), Fields(Safety("Burst Demand", weeks, manual: 10)));
        Assert.Equal((null, 0.0, 4.0), Fields(Safety("Steady Demand", weeks, manual: 4, activity: "Inactive")));
        Assert.Equal((null, 0.0, 4.0), Fields(Safety("Single Demand", weeks, manual: 4)));
        Assert.Equal((null, 0.0, 0.0), Fields(Safety("Stock Only", weeks, manual: null, lead: null)));

        static (double?, double, double) Fields(ItemSafety s) => (s.RecommendedServiceLevel, s.DynamicSafetyStock, s.FinalSafetyStock);
    }

    private sealed class ToleranceComparer : IEqualityComparer<(double, double)>
    {
        public bool Equals((double, double) x, (double, double) y) => x.Item1 == y.Item1 && Math.Abs(x.Item2 - y.Item2) <= 1e-12;
        public int GetHashCode((double, double) obj) => 0;
    }

    /// <summary>
    /// The rows the Python version stored, computed again from the orders as it dated them, the classification it stored
    /// and the master data, every row of an item with orders. Items without safety stock come out as stored. The service
    /// level is 2 × sigmoid - 1 of the range where Python took the sigmoid: 2 × stored - 0.95, give or take the rounding.
    /// Intermittent stock, which Python computed as meant, differs by Z alone; Steady stock, Python's of one week, by Z and
    /// the square root of the lead weeks.
    /// </summary>
    [WarehouseFact]
    public void The_stored_safety_stock_comes_out_again_with_the_corrections()
    {
        DateOnly asOf = new(2025, 7, 18);
        using DataFrame history = Warehouse.Table("DEMANDHISTORY"), iim = Warehouse.Table("IIM"), iwi = Warehouse.Table("IWI"), safety = Warehouse.Table("ITEM_SAFETY");
        using DataFrame lines = PythonWeeks.Redate(history, asOf), replacements = Warehouse.Table("DPS");
        using DataFrame classes = Warehouse.Table("ITEM_DEMAND_TYPE"), costs = iim.Select("ITEMNUM", "ISCST");
        using DataFrame warehouseItems = iwi.Select("ITEMNUM", "Warehouse", "WLEAD", "WSAFE");
        using DataFrame types = classes.Select("ITEMNUM", "Warehouse", "DemandType"), joined = safety.Join(types, ["ITEMNUM", "Warehouse"], JoinType.Left);
        using DataFrame stored = joined.Sort(["ITEMNUM", "Warehouse"]);

        IQueryable<ItemSafety> query = SafetyStock.Of(
            lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(), classes.AsQueryable<DemandClass>(), costs.AsQueryable<ItemCost>(),
            warehouseItems.AsQueryable<WarehouseItem>(), asOf, AsPython.Safety, AsPython.Forecast);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        Dictionary<(string, string), ItemSafety> computed = query.ToList().ToDictionary(s => (s.ITEMNUM, s.Warehouse));
        List<StoredSafety> expected = stored.AsQueryable<StoredSafety>().ToList();
        Dictionary<(string, string), long?> leads = warehouseItems.AsQueryable<WarehouseItem>().ToList().ToDictionary(w => (w.ITEMNUM, w.Warehouse), w => w.WLEAD);

        Assert.Equal(55, expected.Count(e => !computed.ContainsKey((e.ITEMNUM, e.Warehouse))));
        List<string> differing = [];
        foreach (StoredSafety e in expected)
        {
            if (!computed.TryGetValue((e.ITEMNUM, e.Warehouse), out ItemSafety? c)) continue;
            bool same = e.RecommendedServiceLevel is not double old
                ? (c.RecommendedServiceLevel, c.DynamicSafetyStock, c.FinalSafetyStock) == (null, e.DynamicSafetyStock, e.FinalSafetyStock)
                : c.RecommendedServiceLevel is double level && Math.Abs(level - (old == 0.85 ? 0.85 : 2 * old - 0.95)) <= 1.5e-4
                    && (e.DemandType is not ("Steady Demand" or "Intermittent Demand")
                        || Math.Abs(c.DynamicSafetyStock / Normal.Quantile(level) / Scale(e) - e.DynamicSafetyStock / Normal.Quantile(old))
                            <= 0.005 / Normal.Quantile(level) / Scale(e) + 0.005 / Normal.Quantile(old) + 1e-9);
            if (!same) differing.Add($"{e}\n  {c}");
        }
        Assert.True(differing.Count == 0, $"{differing.Count} differ:\n" + string.Join("\n", differing.Take(30)));

        double Scale(StoredSafety e) => e.DemandType == "Steady Demand" ? Math.Sqrt(Math.Max(Math.Ceiling((leads.GetValueOrDefault((e.ITEMNUM, e.Warehouse)) is long d and > 0 ? d : 7) / 7.0), 1)) : 1;
    }

    private sealed record StoredSafety(
        string ITEMNUM, string Warehouse, double? RecommendedServiceLevel, double DynamicSafetyStock, double FinalSafetyStock, DateOnly SafetyCalcDate, string? DemandType);
}
