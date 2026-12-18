using QMS.Core.Fcl;

namespace QMS.Tests;

public sealed class ConsolidationTests
{
    private static readonly DateOnly AsOf = new(2025, 7, 18);

    // 21 days by sea (3 weeks); 100 kg a piece, 50 litres, 200 yen a kilogram.
    private static SeaPlanItem Item(string name, double available, long now, double weekly, double safety = 20, string vendor = "v") =>
        new(new FclItem(name, "1", vendor, 21, 100, 50, 100 * 200, 1, vendor), available, 0, safety, now, [.. Enumerable.Repeat(weekly, 12)]);

    [Fact]
    public void Coming_orders_are_MRPs_own_the_forecast_coming_true()
    {
        // Now: 3 weeks of 10 and 20 to keep, less 25: 25. Then each week what the week took: 10.
        var orders = Consolidation.Projected(Item("a", 25, 25, 10), 5);

        Assert.Equal([(0, 25L), (1, 10L), (2, 10L), (3, 10L), (4, 10L)], orders);
    }

    [Fact]
    public void Without_MRPs_order_now_week_0_is_projected_on_the_safety_stock_given()
    {
        // Half the safety stock, 10: 30 and 10 less 25, 15 now; then the week's 10.
        SeaPlanItem item = Item("a", 25, 25, 10) with { Safety = 10, NowQty = null };

        Assert.Equal([(0, 15L), (1, 10L), (2, 10L)], Consolidation.Projected(item, 3));
    }

    [Fact]
    public void Nothing_comes_while_the_stock_lasts()
    {
        // 80 on hand: in week j, 30 over the lead and 20 to keep against 80 − 10j; exactly met in week 3, short from week 4.
        var orders = Consolidation.Projected(Item("a", 80, 0, 10), 6);

        Assert.Equal([(4, 10L), (5, 10L)], orders);
    }

    [Fact]
    public void Lines_due_later_come_now_to_fill_a_box_and_say_so()
    {
        // Two items, 3 t a week together: a box at a cheap price draws the coming weeks into this one.
        Dictionary<string, Lane> lanes = new() { ["v"] = new(12_000, 40_000, 100_000, Domestic: 35_000) };
        SeaPlanItem[] items = [Item("a", 25, 25, 18), Item("b", 25, 25, 12)];

        List<ConsolidationLine> lines = Consolidation.Plan(items, lanes, AsOf, 8);

        Assert.Contains(lines, l => l.Plan == Consolidation.Pulled && l.ShipWeek == 0);
        ConsolidationLine now = lines.First(l => l.ShipWeek == 0);
        Assert.True(now.WeekBoxes >= 1, $"{now}");
        Assert.All(lines.Where(l => l.ShipWeek == 0), l => Assert.Equal((now.WeekKg, now.WeekFreight), (l.WeekKg, l.WeekFreight)));
        Assert.All(lines, l => Assert.Equal(l.ShipWeek < l.DueWeek ? Consolidation.Pulled : Consolidation.Due, l.Plan));
        Assert.All(lines, l => Assert.Equal(new DateOnly(2025, 7, 14).AddDays(7 * (int)l.ShipWeek), l.ShipWeekStart));
    }

    [Fact]
    public void A_vendor_without_sea_charges_ships_each_line_when_due()
    {
        List<ConsolidationLine> lines = Consolidation.Plan([Item("a", 25, 25, 10, vendor: "unknown")], new Dictionary<string, Lane>(), AsOf, 4);

        Assert.All(lines, l => Assert.Equal((l.DueWeek, Consolidation.Due, (long?)null), (l.ShipWeek, l.Plan, l.WeekBoxes)));
    }
}
