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
            new[] { new ItemCost("a", cost) }.AsPolarsQueryable(), stocked.AsPolarsQueryable(), AsOf));
    }

    /// <summary>score_service_level, as Python computes it.</summary>
    private static double Service(double cv, double cost, double lead) =>
        Math.Round((0.85 + 0.1 / (1 + Math.Exp(-(cv * (Math.Log(1 + lead) / Math.Log(361)) / Math.Log(1 + cost))))) * 10_000) / 10_000;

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
        Assert.Equal(0.9, Safety("Steady Demand", weeks, lead: 0).RecommendedServiceLevel); // the sigmoid of 0
        Assert.Equal(0.85, Safety("Steady Demand", weeks, cost: null).RecommendedServiceLevel);
        Assert.Equal(0.85, Safety("Steady Demand", weeks, cost: 0).RecommendedServiceLevel);
        Assert.Equal(0.85, Safety("Steady Demand", weeks, cv: double.PositiveInfinity).RecommendedServiceLevel);
        Assert.Equal(0.85, Safety("Steady Demand", weeks, lead: null, manual: null).RecommendedServiceLevel);
    }

    [Fact]
    public void Steady_seasonal_and_trended_stock_follow_the_deviation_of_the_weeks()
    {
        double[] weeks = [5, 1, 8, 2, 4, 6, 3, 5, 7, 2]; // the cap, 7.55, takes 8 down
        double z = Normal.Quantile(Service(1, 100, 20)), deviation = Deviation(weeks.Select(w => Math.Min(w, 7.55)));

        Assert.Equal(Round(z * deviation), Safety("Steady Demand", weeks, lead: 20).DynamicSafetyStock);
        Assert.Equal(Round(z * deviation), Safety("Seasonal Demand", weeks, lead: 20).DynamicSafetyStock);
        Assert.Equal(Round(z * deviation * Math.Sqrt(3)), Safety("Trended Demand", weeks, lead: 20).DynamicSafetyStock); // 20 days: 3 weeks
        Assert.Equal(100, Safety("Steady Demand", weeks, manual: 100).FinalSafetyStock);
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
    public void Burst_cold_and_other_items_keep_the_stock_set_by_hand()
    {
        double[] weeks = [5, 1, 8, 2, 4, 6, 3, 5, 7, 2];

        Assert.Equal((Service(1, 100, 14), 0.0, 4.0), Fields(Safety("Burst Demand", weeks, manual: 4)));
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
    /// and the master data: every row of an item with orders.
    /// </summary>
    [WarehouseFact]
    public void The_stored_safety_stock_comes_out_again()
    {
        DateOnly asOf = new(2025, 7, 18);
        string path = Path.Combine(_folder, "warehouse.duckdb");
        SqliteImport.Run(WarehouseFactAttribute.Database, path);
        using var warehouse = new DuckDbAdbc(path);
        using DataFrame lines = PythonWeeks.Redate(warehouse.Query("SELECT * FROM DEMANDHISTORY"), asOf), replacements = warehouse.Query("SELECT * FROM DPS");
        using DataFrame classes = warehouse.Query("SELECT * FROM ITEM_DEMAND_TYPE"), costs = warehouse.Query("SELECT ITEMNUM, ISCST FROM IIM");
        using DataFrame warehouseItems = warehouse.Query("SELECT ITEMNUM, Warehouse, WLEAD, WSAFE FROM IWI");
        using DataFrame stored = warehouse.Query("SELECT * FROM ITEM_SAFETY ORDER BY ITEMNUM, Warehouse");

        IQueryable<ItemSafety> query = SafetyStock.Of(
            lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(), classes.AsQueryable<DemandClass>(), costs.AsQueryable<ItemCost>(),
            warehouseItems.AsQueryable<WarehouseItem>(), asOf);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        Dictionary<(string, string), ItemSafety> computed = query.ToList().ToDictionary(s => (s.ITEMNUM, s.Warehouse));
        List<ItemSafety> expected = stored.AsQueryable<ItemSafety>().ToList();

        Assert.Equal(55, expected.Count(e => !computed.ContainsKey((e.ITEMNUM, e.Warehouse))));
        var differing = expected
            .Where(e => computed.TryGetValue((e.ITEMNUM, e.Warehouse), out ItemSafety? c) && !Same(e, c))
            .Select(e => $"{e}\n  {computed[(e.ITEMNUM, e.Warehouse)]}")
            .ToList();
        Assert.True(differing.Count == 0, $"{differing.Count} differ:\n" + string.Join("\n", differing.Take(30)));

        // Intermittent stock is stored unrounded, its last digits as the sums ran.
        static bool Same(ItemSafety stored, ItemSafety computed) =>
            stored with { FinalSafetyStock = 0, SafetyCalcDate = default } == computed with { FinalSafetyStock = 0, SafetyCalcDate = default }
            && Math.Abs(stored.FinalSafetyStock - computed.FinalSafetyStock) <= 1e-12 * Math.Max(1, stored.FinalSafetyStock);
    }
}
