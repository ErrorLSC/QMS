using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;

namespace QMS.Tests;

public sealed class MlSafetyTests
{
    private static readonly DateOnly Cut = new(2025, 6, 29); // a Sunday
    private static readonly DateOnly Monday = new(2025, 6, 23); // the cut's week

    [Fact]
    public void Samples_are_labelled_over_each_items_own_lead_time()
    {
        // 1 to 10 in weeks 9 to 0 before the cut's; a lead time of three weeks (15 days, weeks begun).
        DemandLine[] lines = [.. Enumerable.Range(0, 10).Select(ago => new DemandLine("a", "1", Monday.AddDays(-7 * ago), 10 - ago))];
        IQueryable<MlSample> query = MlForecast.Samples(
            lines.AsPolarsQueryable(), Array.Empty<Replacement>().AsPolarsQueryable(), Array.Empty<ItemCost>().AsPolarsQueryable(),
            MlSafety.Horizons(new[] { new WarehouseItem("a", "1", 15, 0) }.AsPolarsQueryable()), Cut);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        List<MlSample> samples = query.ToList();

        Assert.All(samples, s => Assert.Equal(3L, s.Horizon));
        Assert.Null(samples.Single(s => s.Back == 2).Label); // its third week would be after the cut
        Assert.Equal(7.0, samples.Single(s => s.Back == 5).Label); // (6 + 7 + 8) / 3
    }

    [Fact]
    public void The_forest_learns_how_much_demand_a_lead_time_can_bring()
    {
        // Forty items over a year: half 10 in a third of the weeks at random, half 5 every week; a lead time of one week.
        // (A regular pattern would be foreseeable: every other week, none the week after one with demand.)
        Random random = new(7);
        bool[][] busy = [.. Enumerable.Range(0, 40).Select(i => Enumerable.Range(0, 52).Select(_ => random.NextDouble() < 1 / 3.0).ToArray())];
        DemandLine[] lines =
        [
            .. Enumerable.Range(0, 40).SelectMany(i => Enumerable.Range(0, 52)
                .Where(ago => i % 2 == 1 || busy[i][ago])
                .Select(ago => new DemandLine($"i{i}", "1", Monday.AddDays(-7 * ago), i % 2 == 0 ? 10 : 5))),
        ];
        WarehouseItem[] warehouseItems = [.. Enumerable.Range(0, 40).Select(i => new WarehouseItem($"i{i}", "1", 7, 0))];
        ItemSafety[] safeties = [new("i0", "1", 0.9, 0, 0, Cut), new("i1", "1", 0.9, 0, 0, Cut), new("i3", "1", null, 0, 0, Cut)];

        List<LeadQuantile> Learn()
        {
            using DataFrame quantiles = MlSafety.Quantiles(
                lines.AsPolarsQueryable(), Array.Empty<Replacement>().AsPolarsQueryable(), Array.Empty<ItemCost>().AsPolarsQueryable(),
                warehouseItems.AsPolarsQueryable(), safeties.AsPolarsQueryable(), Cut);
            return [.. quantiles.AsQueryable<LeadQuantile>().ToList().OrderBy(q => q.ITEMNUM)];
        }
        List<LeadQuantile> learnt = Learn();

        Assert.Equal(["i0", "i1"], learnt.Select(q => q.ITEMNUM)); // only those with a service level
        Assert.Equal(10, learnt[0].Quantity, 6); // at 0.9, a week of 10: the lumpy item needs it all
        Assert.Equal(5, learnt[1].Quantity, 6);
        Assert.Equal((1, 0.9), (learnt[0].LeadWeeks, learnt[0].ServiceLevel));
        Assert.Equal(learnt, Learn()); // the same forest every run
    }
}
