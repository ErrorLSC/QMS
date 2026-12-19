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

    private static readonly DateOnly Monday = new(2025, 7, 14);

    // A box at 100,000 pays from 2.2 t of LCL at 40,000 a ton and 12,000 a shipment; 35,000 a shipment to clear it.
    private static readonly Dictionary<string, Lane> Lanes = new() { ["v"] = new(12_000, 40_000, 100_000, Domestic: 35_000) };

    private static OpenCargo Open(string line, double kg, int ready, int? needed = null, double? sea = 21, int late = 0) => new(
        "PO", line, "x", "1", "v", kg / 100, kg, kg / 2, kg * 200, AsOf.AddDays(-90), Monday.AddDays(7 * ready - late), needed is int n ? Monday.AddDays(7 * n + 21) : null, sea);

    private static string Show(OpenCargoLine o) => $"{o.POLINE} {o.State} {o.ShipWeek}";

    [Fact]
    public void What_is_on_order_already_fills_the_box_before_lines_due_later_do()
    {
        // 1 t is due a week. Alone, it draws the coming weeks in; with 17 t waiting to be loaded, the box is full, and one
        // for the coming weeks is as cheap next week (nothing to clear here: a shipment less would save that).
        SeaPlanItem[] items = [Item("a", 40, 10, 10)];
        Dictionary<string, Lane> Lanes = new() { ["v"] = new(12_000, 40_000, 100_000) };
        double Early(params OpenCargo[] open) => Consolidation.Plan(items, open, Lanes, AsOf, new ConsolidationSettings()).Lines
            .Where(l => l is { OrderWeek: 0, Plan: Consolidation.Pulled }).Sum(l => l.Kg);
        double alone = Early(), shared = Early(Open("1", 17_000, 0));
        Assert.True(alone >= 3_000, $"{alone}");
        Assert.Equal(0, shared);

        ConsolidationPlan plan = Consolidation.Plan(items, [Open("1", 17_000, 0)], Lanes, AsOf, new ConsolidationSettings());
        OpenCargoLine loaded = Assert.Single(plan.Open);
        ConsolidationLine now = Assert.Single(plan.Lines, l => l.OrderWeek == 0);
        Assert.Equal(("1 Load 0", 18_000.0, 1L), (Show(loaded), loaded.WeekKg!.Value, loaded.WeekBoxes!.Value));
        Assert.Equal((loaded.WeekKg, loaded.WeekFreight), (now.WeekKg, now.WeekFreight)); // one sailing
    }

    [Fact]
    public void Goods_ready_wait_for_a_fuller_box_but_not_past_their_need_nor_the_weeks_allowed()
    {
        // 1 t ready now, 6 t ready in week 2: together they save a shipment and its clearing.
        List<string> Loads(OpenCargo first, int wait = 2) =>
            [.. Consolidation.Plan([], [first, Open("big", 6_000, 2)], Lanes, AsOf, new ConsolidationSettings(MaxWait: wait)).Open.Select(Show)];
        Assert.Equal(["1 Wait 2", "big NotReady 2"], Loads(Open("1", 1_000, 0)));
        Assert.Equal(["1 Wait 2", "big NotReady 2"], Loads(Open("1", 1_000, 0, needed: 2)));
        Assert.Equal(["1 Load 0", "big NotReady 2"], Loads(Open("1", 1_000, 0, needed: 0)));
        Assert.Equal(["1 Load 0", "big NotReady 2"], Loads(Open("1", 1_000, 0), wait: 0));
        Assert.Equal(["1 Load 0", "big NotReady 2"], Loads(Open("1", 1_000, 0, needed: 9, sea: null))); // no days at sea known
    }

    [Fact]
    public void A_line_long_overdue_is_not_counted_on_but_listed()
    {
        ConsolidationPlan plan = Consolidation.Plan([], [Open("late", 1_000, 0, late: 31), Open("stuck", 9_000, 0, late: 32)], Lanes, AsOf, new ConsolidationSettings());
        Assert.Equal(["late Load 0", "stuck Stuck "], plan.Open.Select(Show)); // 35 and 36 days before the as-of, a Friday
        Assert.Equal(1_000, plan.Open[0].WeekKg);
        Assert.Null(plan.Open[1].WeekFreight);
    }

    [Fact]
    public void A_line_sails_when_the_vendor_has_it_ready_so_a_slow_one_is_ordered_before_a_fast_one_for_the_same_box()
    {
        // Each needs 3 t in week 4; the slow one takes 4 weeks to be ready, the fast none.
        SeaPlanItem Due(string name, int ready) => Item(name, 0, 0, 0, safety: 0) with { NowQty = 30, ReadyWeeks = ready };
        ConsolidationPlan plan = Consolidation.Plan([Due("slow", 4), Due("fast", 0)], [], Lanes, AsOf, new ConsolidationSettings());
        Assert.Equal(["fast 0 0", "slow 0 4"], plan.Lines.Select(l => $"{l.ITEMNUM} {l.OrderWeek} {l.ShipWeek}").Order());
        Assert.All(plan.Lines, l => Assert.Equal((3_000.0, Monday.AddDays(7 * (int)l.ShipWeek)), (l.WeekKg!.Value, l.ShipWeekStart))); // apart
        Assert.Equal((0, 0, -1, 1), (Consolidation.WeekOf(Monday, AsOf), Consolidation.WeekOf(AsOf.AddDays(2), AsOf), Consolidation.WeekOf(Monday.AddDays(-1), AsOf), Consolidation.WeekOf(AsOf.AddDays(3), AsOf)));
    }
}
