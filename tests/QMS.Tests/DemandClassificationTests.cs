using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class DemandClassificationTests : IDisposable
{
    private readonly string _folder = Directory.CreateTempSubdirectory("qms-class-").FullName;

    public void Dispose() => Directory.Delete(_folder, recursive: true);

    private static readonly DateOnly AsOf = new(2025, 7, 18);

    /// <summary>Orders of one item, the last of them in the week of <see cref="AsOf"/>, the others in the weeks before.</summary>
    private static DemandLine[] Weekly(string item, IEnumerable<double> quantities)
    {
        double[] all = [.. quantities];
        return [.. all.Index().Where(q => q.Item != 0).Select(q => new DemandLine(item, "1", AsOf.AddDays(-7 * (all.Length - 1 - q.Index)), q.Item))];
    }

    private static DemandClass Classify(IEnumerable<double> quantities, ClassifierParams? thresholds = null) =>
        Assert.Single(Classify(Weekly("a", quantities), [new("none", "none", "1", "Y")], [new("a", null)], thresholds));

    private static DemandClass[] Classify(DemandLine[] lines, Replacement[] replacements, ItemMaster[] items, ClassifierParams? thresholds = null) =>
        [.. DemandClassification.Of(lines.AsPolarsQueryable(), replacements.AsPolarsQueryable(), items.AsPolarsQueryable(), AsOf, thresholds)];

    private static IEnumerable<double> Every(int period, int weeks) => Enumerable.Range(0, weeks).Select(i => (weeks - 1 - i) % period == 0 ? 10.0 : 0);

    public static TheoryData<string, string, int, double[]> Examples => new()
    {
        { "New Item", "Active", 8, [.. Every(1, 8)] },
        { "Steady Demand", "Active", 9, [.. Every(1, 9)] },
        { "Single Demand", "Dormant", 0, [10, .. Enumerable.Repeat(0.0, 39)] }, // the one order is capped away
        { "Intermittent Demand", "Inactive", 5, [.. Every(8, 40)] },
        { "Intermittent Demand", "Occasional", 8, [.. Every(5, 40)] }, // ordered in 3 of the last 12 weeks
        { "Trended Demand", "Active", 30, [.. Enumerable.Repeat(1.0, 27), 100, 100, 100] },
        { "Trended Demand", "Active", 30, [.. Enumerable.Range(0, 30).Select(i => 100 * Math.Pow(0.8, i))] }, // falling
        { "Seasonal Demand", "Active", 40, [.. Every(4, 40).Select(q => Math.Max(q, 1))] },
        { "Burst Demand", "Active", 60, [.. Enumerable.Range(0, 60).Select(i => (59 - i) is 3 or 33 or 46 or 56 ? 100.0 : 1)] }, // no trend from start to end, no season
        { "Intermittent Demand", "Occasional", 13, [.. Every(3, 39)] }, // too few zeros for the rule above, too many to be steady
    };

    [Theory]
    [MemberData(nameof(Examples))]
    public void Each_kind_of_demand(string type, string activity, int weeksWithDemand, double[] quantities)
    {
        DemandClass found = Classify(quantities);

        Assert.Equal((type, activity, weeksWithDemand, AsOf), (found.DemandType, found.ActivityLevel, (int)found.WeeksWithDemand, found.ClassifyDate));
    }

    [Fact]
    public void Trend_and_seasonality_are_those_of_the_capped_demand()
    {
        DemandClass found = Classify([3, 1, 4, 1, 5, 9, 2, 6]);

        Assert.Equal(0.7041666666666666, found.TrendSlope!.Value, 1e-12); // both from statsmodels
        Assert.Equal(1.6820312499999999, found.SeasonalStrength!.Value, 1e-12);
    }

    [Fact]
    public void Without_two_cycles_of_weeks_the_other_rules_decide()
    {
        DemandClass found = Classify([1, 1, 1, 1, 100], new() { NewItemWeeks = 2 });

        Assert.Equal(("Burst Demand", null, null), (found.DemandType, found.TrendSlope, found.SeasonalStrength));
    }

    [Fact]
    public void The_metrics_weigh_recent_weeks_more()
    {
        // Weights 0.81, 0.9 and 1; the cap, between 4 and 10, is 10 - 0.1 * 6 = 9.4.
        DemandClass found = Classify([4, 0, 10]);

        double weights = 0.81 + 0.9 + 1, mean = (4 * 0.81 + 9.4) / weights;
        double variance = (0.81 * Math.Pow(4 - mean, 2) + 0.9 * mean * mean + Math.Pow(9.4 - mean, 2)) / weights;
        Assert.Equal(Math.Sqrt(variance) / mean, found.CV!.Value, 1e-12);
        Assert.Equal(1 / 3.0, found.ZeroRatio, 1e-12);
    }

    [Fact]
    public void Demand_capped_to_nothing_varies_infinitely() =>
        Assert.Equal((double.PositiveInfinity, 1.0), (Classify([10, .. Enumerable.Repeat(0.0, 39)]).CV, Classify([10, .. Enumerable.Repeat(0.0, 39)]).ZeroRatio));

    [Fact]
    public void Replaced_items_are_those_flagged_or_whose_demand_moved()
    {
        DemandLine[] lines = [.. Weekly("flagged", Every(1, 20)), .. Weekly("moved", Every(1, 20)), .. Weekly("new", Every(1, 9))];

        DemandClass[] found = Classify(lines, [new("moved", "new", "1", "Y")], [new("flagged", "Y"), new("moved", null), new("new", null)]);

        Assert.Equal(
            [
                new("flagged", "1", "Replaced", 0, 1, null, null, null, "Dormant", AsOf),
                new("moved", "1", "Replaced", 0, 1, null, null, null, "Dormant", AsOf),
            ],
            found[..2]);
        Assert.Equal(("new", "Steady Demand", 20L), (found[2].ITEMNUM, found[2].DemandType, found[2].WeeksWithDemand)); // the moved history
    }

    [Fact]
    public void The_thresholds_are_the_callers()
    {
        double[] weekly = [.. Every(1, 20)];

        Assert.Equal("Steady Demand", Classify(weekly).DemandType);
        Assert.Equal("New Item", Classify(weekly, new() { NewItemWeeks = 20 }).DemandType);
    }

    /// <summary>
    /// Every row the Python version stored on the last day of the data, computed again from the orders, dated as it counted
    /// them. It knew neither trend nor season, so no demand may be trended or seasonal here.
    /// </summary>
    [WarehouseFact]
    public void The_stored_classification_comes_out_again()
    {
        DateOnly asOf = new(2025, 7, 18);
        string path = Path.Combine(_folder, "warehouse.duckdb");
        SqliteImport.Run(WarehouseFactAttribute.Database, path);
        using var warehouse = new DuckDbAdbc(path);
        using DataFrame lines = PythonWeeks.Redate(warehouse.Query("SELECT * FROM DEMANDHISTORY"), asOf), replacements = warehouse.Query("SELECT * FROM DPS"), items = warehouse.Query("SELECT * FROM IIM");
        using DataFrame stored = warehouse.Query("SELECT * FROM ITEM_DEMAND_TYPE WHERE ClassifyDate = '2025-07-18' ORDER BY ITEMNUM, Warehouse");

        IQueryable<DemandClass> query = DemandClassification.Of(
            lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(), items.AsQueryable<ItemMaster>(), asOf,
            new() { TrendSlope = double.PositiveInfinity, SeasonalStrength = double.PositiveInfinity });
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        List<DemandClass> classes = query.ToList(), expected = stored.AsQueryable<DemandClass>().ToList();

        Assert.Equal(6139, expected.Count);
        Assert.Equal(expected.Select(Exact), classes.Select(c => Exact(c) with { TrendSlope = null, SeasonalStrength = null }));
        Assert.All(expected.Zip(classes), pair =>
        {
            Assert.Equal(pair.First.ZeroRatio, pair.Second.ZeroRatio, 1e-12);
            Assert.True(pair.First.CV == pair.Second.CV || Math.Abs(pair.First.CV!.Value - pair.Second.CV!.Value) <= 1e-9 * pair.First.CV, $"{pair}");
        });

        static DemandClass Exact(DemandClass c) => c with { ZeroRatio = 0, CV = null };
    }
}
