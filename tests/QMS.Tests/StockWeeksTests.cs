using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Bins;
using QMS.Core.Demand;
using QMS.Core.LeadTime;
using QMS.Core.Planning;

namespace QMS.Tests;

/// <summary>The warehouse week by week: what each bin held, estimated, and what it will by the inventory plan.</summary>
public sealed class StockWeeksTests
{
    private static readonly DateOnly Friday = new(2025, 7, 18), Second = new(2025, 7, 21), Third = new(2025, 7, 28), August = new(2025, 8, 1);

    private static InventoryMove Due(string item, DateOnly start, double quantity, string warehouse = "5") => new(item, warehouse, start, start, InventoryPlan.Inbound, quantity);

    private static Peg Wanted(string item, string kind, DateOnly need, double quantity) => new(item, "5", kind, $"{need}", need, "", "", "", null, quantity, null);

    /// <summary>a lies in two bins; b is at home in B, where a lies too, and has none left; c has no bin; d only lies there.</summary>
    private static BinMap Map() => new(
        Friday, "5", [new("5", "A", 1, 1, 1), new("5", "B", 3, 1, 1), new("5", "D", 5, 1, 1)],
        [new("A", "a", null, 10, 1), new("B", "a", null, 4, 1), new("D", "d", null, 3, 1)], [], [], [], [], [new("c", null, null, null, null, 0, 5, 0)], 0,
        new[] { "A", "B", "D" }.ToDictionary(b => b, b => new BinSize(b, Slotting.Shelf, 1, 1, 0.1, false, 1, false)), // 100 litres each
        new Dictionary<string, double> { ["a"] = 5, ["b"] = 10, ["d"] = 1 }, new Dictionary<string, string> { ["a"] = "A", ["b"] = "B", ["d"] = "D" });

    private static StockWeeks Weeks(InventoryMove[] plan, Peg[] pegs, ProposedArrival[] proposed, OnHand[] stock, Delivery[]? received = null, OrderLine[]? orders = null)
    {
        using DataFrame calendar = PlanCalendar.Of(Friday, 3), gone = StockWeeks.CalendarBack(Friday, DayOfWeek.Monday);
        IQueryable<CalendarDay> days = calendar.AsQueryable<CalendarDay>(), past = gone.AsQueryable<CalendarDay>();
        IQueryable<StockMoves> ahead = StockWeeks.Ahead(plan.AsPolarsQueryable(), pegs.AsPolarsQueryable(), proposed.AsPolarsQueryable(), days, "5", Friday);
        IQueryable<StockMoves> back = StockWeeks.Back((received ?? []).AsPolarsQueryable(), (orders ?? []).AsPolarsQueryable(), pegs.AsPolarsQueryable(), past, "5", Friday);
        IQueryable<StockNow> opening = StockWeeks.Opening(stock.AsPolarsQueryable(), "5");
        foreach (string plans in new[] { ahead.Explain(), back.Explain(), opening.Explain(), StockWeeks.BucketsOf(days).Explain() })
            Assert.StartsWith("[Query Plan - 100% Native Pushdown]", plans);
        return StockWeeks.Of(Map(), opening.ToList(), StockWeeks.BucketsOf(past).ToList(), back.ToList(), StockWeeks.BucketsOf(days).ToList(), ahead.ToList());
    }

    private static string Show(StockWeeks weeks, string? bin, string item, bool ahead = true)
    {
        double[] pieces = weeks.Lots.Single(l => l.WLOC == bin && l.ITEMNUM == item).Pieces;
        return string.Join(" ", (ahead ? pieces[weeks.Now..] : pieces[(weeks.Now - 3)..(weeks.Now + 1)]).Select(p => p.ToString("0.##", System.Globalization.CultureInfo.InvariantCulture)));
    }

    [Fact]
    public void Bins_empty_and_fill_as_the_plan_goes()
    {
        StockWeeks weeks = Weeks(
            [Due("a", August, 30), Due("b", Second, 4), Due("b", Second, 1, "6"), Due("c", Third, 5), new("a", "5", Second, Second, InventoryPlan.Demand, -99)],
            [
                Wanted("a", Pegging.Allocated, Friday, 2), Wanted("a", Pegging.Order, new(2025, 7, 23), 4), Wanted("a", Pegging.Forecast, Second, 7), Wanted("a", Pegging.Forecast, Third, 8.75),
                Wanted("a", Pegging.Safety, Friday, 50),
            ],
            [new("b", "5", new(2025, 7, 29), 9), new("c", "5", new(2025, 7, 1), 2), new("b", "6", Third, 99), new("b", "5", Third.AddYears(1), 99), new("a", "5", Third, 0)],
            [new("a", "5", 14, 12), new("a", "6", 50, 0), new("d", "5", 3, 3)]);
        int now = weeks.Now;
        Assert.Equal([Friday, Friday, Second, Third, August, new(2025, 8, 4)], weeks.Buckets.Skip(now).Select((b, i) => i == 0 ? b.End : b.First));

        // 2 allocated leave first, from the home bin; then 11, the last 3 of them from the other; then nothing is left and 4 are owed,
        // of a forecast week with 4 of its days in July, 3 in August.
        Assert.Equal("10 8 0 0 22.25 22.25", Show(weeks, "A", "a"));
        Assert.Equal("4 4 1 0 0 0", Show(weeks, "B", "a"));
        Assert.Equal(new RunsOut("a", "A", now + 3, 4), Assert.Single(weeks.Out));
        Assert.Equal("0 0 4 13 13 13", Show(weeks, "B", "b")); // 4 on their way, 9 proposed
        Assert.Equal("3 3 3 3 3 3", Show(weeks, "D", "d"));
        // Who takes it: the orders, then the forecast; what was owed is served when goods come.
        Assert.Equal([(1, 0.0, 2.0, 0.0), (2, 0, 4, 7), (3, 0, 0, 1), (4, 30, 0, 7.75)], weeks.Flows.Where(f => f.ITEMNUM == "a").Select(f => (f.Step - now, f.Received, f.Orders, f.Forecast)));
        Assert.Equal([(4.0, 0.0), (0, 9)], weeks.Flows.Where(f => f.ITEMNUM == "b").Select(f => (f.Received, f.Proposed)));

        // Both come to more than the 100 litres there are; c has no bin to go to.
        Assert.Equal([new("B", now + 3, 1.3), new Overflow("A", now + 4, 1.1125)], weeks.Overflows);
        Assert.Equal(new Homeless("c", now + 1, 7, true), Assert.Single(weeks.NoBin));
        Assert.Equal("0 2 2 7 7 7", Show(weeks, null, "c"));
    }

    [Fact]
    public void Before_now_the_stock_is_worked_back()
    {
        static Delivery Came(string item, DateOnly day, double quantity) => new("po", "1", "v", "5", item, day, day, null, null, "Air", quantity);
        static OrderLine Sold(string item, DateOnly wanted, double quantity, string order = "o") => new(item, "5", wanted, wanted, quantity, order, "1");
        // c: 5 wanted on the 2nd came on the 15th and went at once.
        // a: 6 came this week, 5 went last week; 3 of the 4 wanted yesterday wait still. d: 8 came last week, more than there are. b: 2 sold, its last.
        StockWeeks weeks = Weeks([], [Wanted("a", Pegging.Allocated, Friday, 3)], [], [new("a", "5", 14, 11), new("d", "5", 3, 3)],
            [Came("a", new(2025, 7, 15), 6), Came("d", new(2025, 7, 9), 8), Came("c", new(2025, 7, 15), 5), Came("a", new(2024, 1, 1), 99), Came("a", Friday.AddDays(1), 99)],
            [Sold("c", new(2025, 7, 2), 5), Sold("a", Friday.AddDays(-1), 4, "p"), Sold("a", new(2025, 7, 10), 5), Sold("a", new(2025, 7, 2), -1), Sold("b", new(2025, 7, 10), 2), Sold("a", Friday.AddDays(3), 50)]);
        Assert.Equal(Friday, weeks.Buckets[weeks.Now].End);
        Assert.Equal((new DateOnly(2025, 4, 14), new DateOnly(2025, 7, 13)), (weeks.Buckets[0].First, weeks.Buckets[weeks.Now - 1].End));
        // Now 10 in A and 4 in B; before this week 9 in all, 14 before the last, and 13 before the one that came back.
        Assert.Equal("9 10 5 10", Show(weeks, "A", "a", ahead: false));
        Assert.Equal("4 4 4 4", Show(weeks, "B", "a", ahead: false));
        Assert.Equal("2 2 0 0", Show(weeks, "B", "b", ahead: false));
        Assert.Equal("0 0 3 3", Show(weeks, "D", "d", ahead: false));
        Assert.DoesNotContain(weeks.Lots, l => l.ITEMNUM == "c");
        Assert.Equal((weeks.Now, 5, 5), weeks.Flows.Where(f => f.ITEMNUM == "c").Select(f => (f.Step, f.Received, f.Orders)).Single());
        Assert.Equal((6, 1), weeks.Flows.Where(f => f.ITEMNUM == "a" && f.Step == weeks.Now).Select(f => (f.Received, f.Orders)).Single());
        Assert.Equal(["d"], weeks.Unexplained);
        Assert.Empty(weeks.Overflows);
    }

    [Fact]
    public void Without_movements_the_bins_stay_as_they_are()
    {
        StockWeeks weeks = Weeks([], [], [], [new("a", "5", 14, 14), new("d", "5", 3, 3)]);
        Assert.Equal(Map().Stock.Select(s => (s.LOCATION, s.ITEMNUM, s.QTYOH)).Order(), weeks.Lots.Select(l => (l.WLOC!, l.ITEMNUM, l.Pieces[0])).Order());
        Assert.All(weeks.Lots, l => Assert.Single(l.Pieces.Distinct()));
        Assert.Empty(weeks.Flows);
        Assert.Empty(weeks.Out);
    }
}
