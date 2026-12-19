using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Bins;
using QMS.Core.Demand;
using QMS.Core.Planning;

namespace QMS.Tests;

/// <summary>The warehouse over the inventory plan: what each bin holds at the end of every bucket.</summary>
public sealed class StockAheadTests
{
    private static readonly DateOnly Friday = new(2025, 7, 18), First = new(2025, 7, 14), Second = new(2025, 7, 21), Third = new(2025, 7, 28), August = new(2025, 8, 1);

    private static InventoryMove Move(string item, DateOnly start, double quantity, string warehouse = "5") =>
        new(item, warehouse, start, start, quantity > 0 ? InventoryPlan.Inbound : InventoryPlan.Demand, quantity);

    /// <summary>a lies in two bins; b is at home in B, where a lies too, and has none left; c has no bin; d only lies there.</summary>
    private static BinMap Map() => new(
        Friday, "5", [new("5", "A", 1, 1, 1), new("5", "B", 3, 1, 1), new("5", "D", 5, 1, 1)],
        [new("A", "a", null, 10, 1), new("B", "a", null, 4, 1), new("D", "d", null, 3, 1)], [], [], [], [], [new("c", null, null, null, null, 0, 5, 0)], 0,
        new[] { "A", "B", "D" }.ToDictionary(b => b, b => new BinSize(b, Slotting.Shelf, 1, 1, 0.1, false, 1, false)), // 100 litres each
        new Dictionary<string, double> { ["a"] = 5, ["b"] = 10, ["d"] = 1 }, new Dictionary<string, string> { ["a"] = "A", ["b"] = "B", ["d"] = "D" });

    private static StockAhead Ahead(InventoryMove[] plan, ProposedArrival[] orders, OnHand[] stock)
    {
        using DataFrame calendar = PlanCalendar.Of(Friday, 3);
        IQueryable<CalendarDay> days = calendar.AsQueryable<CalendarDay>();
        IQueryable<StockChange> balance = StockAhead.Balance(plan.AsPolarsQueryable(), orders.AsPolarsQueryable(), days, stock.AsPolarsQueryable(), "5", Friday);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", balance.Explain());
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", StockAhead.BucketsOf(days).Explain());
        return StockAhead.Of(Map(), StockAhead.BucketsOf(days).ToList(), balance.ToList());
    }

    private static string Show(StockAhead ahead, string? bin, string item) =>
        string.Join(" ", ahead.Lots.Single(l => l.WLOC == bin && l.ITEMNUM == item).Pieces.Select(p => p.ToString("0.##", System.Globalization.CultureInfo.InvariantCulture)));

    [Fact]
    public void Bins_empty_and_fill_as_the_plan_goes()
    {
        StockAhead ahead = Ahead(
            [Move("a", Second, -11), Move("a", Third, -5), Move("a", August, 30), Move("b", Second, 4), Move("b", Second, 1, "6"), Move("c", Third, 5)],
            [new("b", "5", new(2025, 7, 29), 9), new("c", "5", new(2025, 7, 1), 2), new("b", "6", Third, 99), new("b", "5", Third.AddYears(1), 99), new("a", "5", Third, 0)],
            [new("a", "5", 14, 12), new("a", "6", 50, 0), new("d", "5", 3, 3)]);
        Assert.Equal([First, Second, Third, August, new(2025, 8, 4)], ahead.Buckets.Select(b => b.Start));
        Assert.Equal((Friday, new DateOnly(2025, 7, 20)), (ahead.Buckets[0].First, ahead.Buckets[0].End));

        // 2 allocated leave first, from the home bin; then 11, the last 3 of them from the other; then nothing is left and 4 are owed.
        Assert.Equal("10 8 0 0 26 26", Show(ahead, "A", "a"));
        Assert.Equal("4 4 1 0 0 0", Show(ahead, "B", "a"));
        Assert.Equal(new RunsOut("a", "A", 3, 4), Assert.Single(ahead.Out));
        Assert.Equal([12, 1, -4, 26], ahead.Changes.Where(c => c.ITEMNUM == "a").Select(c => c.Left));
        Assert.Equal("0 0 4 13 13 13", Show(ahead, "B", "b")); // 4 on their way, 9 proposed
        Assert.Equal("3 3 3 3 3 3", Show(ahead, "D", "d"));

        // Both come to more than the 100 litres there are; c has no bin to go to.
        Assert.Equal([new("B", 3, 1.3), new Overflow("A", 4, 1.3)], ahead.Overflows);
        Assert.Equal(new Homeless("c", 1, 7, true), Assert.Single(ahead.NoBin));
        Assert.Equal("0 2 2 7 7 7", Show(ahead, null, "c"));
    }

    [Fact]
    public void Without_movements_the_bins_stay_as_they_are()
    {
        StockAhead ahead = Ahead([], [], [new("a", "5", 14, 14)]);
        Assert.Equal(Map().Stock.Select(s => (s.LOCATION, s.ITEMNUM, s.QTYOH)).Order(), ahead.Lots.Select(l => (l.WLOC!, l.ITEMNUM, l.Pieces[0])).Order());
        Assert.All(ahead.Lots, l => Assert.Single(l.Pieces.Distinct()));
        Assert.Empty(ahead.Out);
        Assert.Empty(ahead.Overflows);
    }
}
