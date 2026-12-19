using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Web;

namespace QMS.Tests;

/// <summary>Demand that leaps, demand that falls away, and history that went missing.</summary>
public sealed class DemandAlertsTests
{
    private static readonly DateOnly Friday = new(2025, 7, 18);

    private static AskedLine Line(string item, int daysAgo, double quantity, string customer = "c1", string warehouse = "1") =>
        new(item, warehouse, Friday.AddDays(-daysAgo), Friday.AddDays(-daysAgo), quantity, $"{item}{daysAgo}{customer}", customer);

    /// <summary>An order every seven days of the year before the last four weeks, and <paramref name="recent"/> in each of those.</summary>
    private static IEnumerable<AskedLine> Weekly(string item, double usual, double recent) =>
        Enumerable.Range(0, 56).Select(w => Line(item, 7 * w, w < 4 ? recent : usual)).Where(l => l.LQORD != 0);

    private static IReadOnlyList<DemandAlert> Alerts(IEnumerable<AskedLine> lines, double available = 0, double onOrder = 0)
    {
        AskedLine[] asked = [.. lines];
        string[] items = [.. asked.Select(l => l.ITEMNUM).Distinct()];
        return DemandAlerts.Of(asked.AsPolarsQueryable(), items.Select(i => new ItemDescription(i, $"NAME {i}", null, null, "ROCK")).AsPolarsQueryable(), items.Select(i => new ItemCost(i, 100)).AsPolarsQueryable(),
            items.Select(i => new Stock(i, "1", available, onOrder)).AsPolarsQueryable(), items.Select(i => new WarehouseItem(i, "1", 60, null)).AsPolarsQueryable(), Friday);
    }

    [Fact]
    public void Its_queries_run_in_the_engine()
    {
        IQueryable<AskedLine> asked = Weekly("a", 5, 5).AsPolarsQueryable();
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", DemandAlerts.Changed(DemandAlerts.Spread(asked, Friday)).Explain());
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]",
            DemandAlerts.Weeks(asked, new[] { new ItemDescription("a", null, null, null, "ROCK") }.AsPolarsQueryable(), new[] { new ItemCost("a", 1) }.AsPolarsQueryable(), Friday).Explain());
    }

    [Fact]
    public void A_few_large_orders_of_one_customer_are_a_surge_that_says_who_and_whether_the_stock_lasts()
    {
        DemandAlert a = Assert.Single(Alerts([.. Weekly("rod", 5, 5), Line("rod", 3, 100, "mine"), Line("rod", 2, 80, "mine")], available: 40, onOrder: 10));

        Assert.Equal((DemandAlerts.Surge, "rod", "NAME rod", 200, 20, 20, 20), (a.Kind, a.ITEMNUM, a.ITEMDESC, a.Recent, a.Usual, a.Most, a.Least));
        Assert.Equal((18_000, "mine", 1, 100), (a.ChangeValue, a.TopCustomer, a.TopShare, a.LargestLine));
        Assert.Equal((7, 60), (a.CoverDays, a.LeadDays)); // 50 pieces at 200 in 28 days
        Assert.Equal("runs out in 7 days, a new order takes 60", DemandBook.Consequence(a));
    }

    [Fact]
    public void Demand_that_falls_away_is_a_drop_with_what_is_still_on_order()
    {
        DemandAlert a = Assert.Single(Alerts(Weekly("kit", 10, 0), available: 30, onOrder: 500));
        Assert.Equal((DemandAlerts.Drop, 0, 40, -4_000, "c1"), (a.Kind, a.Recent, a.Usual, a.ChangeValue, a.TopCustomer));
        Assert.Null(a.CoverDays);
        Assert.Equal("500 still on order", DemandBook.Consequence(a));
        Assert.Equal("576 still on order", DemandBook.Consequence(a with { Recent = 3, Available = -11, OnOrder = 576 })); // a few wait, and far too many come
        Assert.Equal("30 in stock, none sell", DemandBook.Consequence(a with { OnOrder = 0 }));
    }

    [Fact]
    public void What_is_usual_for_an_item_is_no_alert()
    {
        // As ever; a third more; a slow item between two orders; as much as once in the year; one piece more; new goods.
        Assert.Empty(Alerts([.. Weekly("as ever", 5, 5), .. Weekly("more", 6, 8), Line("slow", 60, 3), Line("slow", 200, 3), Line("slow", 350, 3),
            .. Weekly("seen", 5, 25), .. Enumerable.Range(0, 4).Select(i => Line("seen", 200 + i, 25)), Line("rare", 300, 1), Line("rare", 2, 1), Line("new", 60, 1), Line("new", 2, 90)]));
        // Returns count against orders.
        Assert.Empty(Alerts([.. Weekly("returned", 5, 5), Line("returned", 4, 100), Line("returned", 3, -100)]));
    }

    [Fact]
    public void Seven_lines_in_ten_lost_by_the_import_are_a_gap_in_the_data_within_a_fortnight()
    {
        AskedLine[] all = [.. from day in Enumerable.Range(0, 300) from n in Enumerable.Range(0, 10) select Line($"i{n}", day, 1, warehouse: n < 8 ? "1" : "2")];
        Assert.Empty(DemandAlerts.Gaps(all.AsPolarsQueryable(), Friday));

        IEnumerable<AskedLine> Lost(int days, string? warehouse = null) => all.Where(l => l.Ordered <= Friday.AddDays(-days) || (warehouse != null && l.Warehouse != warehouse) || int.Parse(l.ITEMNUM[1..]) % 10 is 0 or 4 or 8);
        DemandAlert gap = Assert.Single(DemandAlerts.Gaps(Lost(14).AsPolarsQueryable(), Friday));
        Assert.Equal((DemandAlerts.DataGap, "", 42, 140), (gap.Kind, gap.Warehouse, gap.Recent, gap.Usual));
        // Eleven days after it began already; and of one warehouse, where the others hide it.
        Assert.Equal((DemandAlerts.DataGap, 63), Assert.Single(DemandAlerts.Gaps(Lost(11).AsPolarsQueryable(), Friday)) is var early ? (early.Kind, early.Recent) : default);
        AskedLine[] two = [.. all, .. all.Select(l => l with { Warehouse = "3" }), .. all.Select(l => l with { Warehouse = "4" })];
        DemandAlert one = Assert.Single(DemandAlerts.Gaps(two.Where(l => l.Warehouse != "3" || l.Ordered <= Friday.AddDays(-14)).AsPolarsQueryable(), Friday));
        Assert.Equal((DemandAlerts.DataGap, "3", 0), (one.Kind, one.Warehouse, one.Recent));
    }

    [Fact]
    public void Lines_lost_at_random_over_the_whole_history_leave_orders_without_their_numbers()
    {
        // Orders of one to eight lines; one line in twenty was cancelled.
        NumberedLine[] all = [.. from order in Enumerable.Range(0, 600) from line in Enumerable.Range(1, order % 8 + 1) where (order * 7 + line) % 20 != 0 select new NumberedLine($"o{order}", $"{line}", Friday.AddDays(-order))];
        Assert.Empty(DemandAlerts.Missing(all.AsPolarsQueryable(), Friday));
        Random random = new(1);
        NumberedLine[] left = [.. all.Where(_ => random.NextDouble() < 0.3)];
        DemandAlert missing = Assert.Single(DemandAlerts.Missing(left.AsPolarsQueryable(), Friday));
        Assert.Equal((DemandAlerts.LinesMissing, left.Length), (missing.Kind, missing.Recent));
        // Nothing else tells: the last fortnight is as thin as those before.
        Assert.Empty(DemandAlerts.Gaps(left.Select(l => new AskedLine("a", "1", l.Ordered, l.Ordered, 1, l.LORD, null)).AsPolarsQueryable(), Friday));
        // Only of late: the years before hide it, the last four weeks do not.
        Assert.Single(DemandAlerts.Missing(all.Where(l => l.Ordered <= Friday.AddDays(-28)).Concat(left.Where(l => l.Ordered > Friday.AddDays(-28))).AsPolarsQueryable(), Friday));
    }

    [Fact]
    public void History_does_not_shrink()
    {
        DateOnly monday = new(2025, 7, 14);
        DemandPulse[] Counted(int weeks, DateOnly last, long lines) => [.. Enumerable.Range(0, weeks).Select(w => new DemandPulse(last.AddDays(-7 * w), "1", "ROCK", lines, 1, 1, Friday))];
        DemandPulse[] before = Counted(30, monday.AddDays(-7), 100);
        Assert.Empty(DemandAlerts.Lost(Counted(31, monday, 100), [], Friday));
        Assert.Empty(DemandAlerts.Lost(Counted(31, monday, 95), before, Friday));
        DemandAlert lost = Assert.Single(DemandAlerts.Lost(Counted(31, monday, 30), before, Friday));
        Assert.Equal((DemandAlerts.HistoryLost, 870, 2_900), (lost.Kind, lost.Recent, lost.Usual)); // its last week was not over
    }

    [Fact]
    public void The_trend_leaves_no_week_out_and_counts_what_was_asked_for()
    {
        DateOnly monday = new(2025, 7, 14);
        DemandBook book = new(Friday, [new(monday, "1", "ROCK", 2, 20, 200, Friday), new(monday, "2", "PARTS", 1, 5, 50, Friday), new(monday.AddDays(-42), "1", "ROCK", 3, 30, 300, Friday)], []);
        Assert.Equal([300, 0, 0, 0, 0, 0, 250], book.Trend(DemandBook.ByValue, null, null).Select(w => w.Value));
        Assert.Equal([3, 0, 0, 0, 0, 0, 2], book.Trend(DemandBook.ByLines, "1", null).Select(w => w.Value));
        Assert.Equal(monday.AddDays(-21), book.Trend(DemandBook.ByPieces, "", "PARTS").First(w => w.Recent).WeekStart);
    }
}
