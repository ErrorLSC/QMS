using Polars.CSharp.Linq;
using QMS.Core.Demand;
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
    public void Lines_due_later_come_now_to_fill_a_container_and_say_so()
    {
        // Two items, 3 t a week together: a container at a cheap price draws the coming weeks into this one.
        Dictionary<string, Lane> lanes = new() { ["v"] = new(12_000, 40_000, 100_000, Domestic: 35_000) };
        SeaPlanItem[] items = [Item("a", 25, 25, 18), Item("b", 25, 25, 12)];

        List<ConsolidationLine> lines = Consolidation.Plan(items, lanes, AsOf, 8);

        Assert.Contains(lines, l => l.Plan == Consolidation.Pulled && l.ShipWeek == 0);
        ConsolidationLine now = lines.First(l => l.ShipWeek == 0);
        Assert.True(now.WeekContainers >= 1, $"{now}");
        Assert.All(lines.Where(l => l.ShipWeek == 0), l => Assert.Equal((now.WeekKg, now.WeekFreight), (l.WeekKg, l.WeekFreight)));
        Assert.All(lines, l => Assert.Equal(l.ShipWeek < l.DueWeek ? Consolidation.Pulled : Consolidation.Due, l.Plan));
        Assert.All(lines, l => Assert.Equal(new DateOnly(2025, 7, 14).AddDays(7 * (int)l.ShipWeek), l.ShipWeekStart));
    }

    [Fact]
    public void A_vendor_without_sea_charges_ships_each_line_when_due()
    {
        List<ConsolidationLine> lines = Consolidation.Plan([Item("a", 25, 25, 10, vendor: "unknown")], new Dictionary<string, Lane>(), AsOf, 4);

        Assert.All(lines, l => Assert.Equal((l.DueWeek, Consolidation.Due, (long?)null), (l.ShipWeek, l.Plan, l.WeekContainers)));
    }

    private static readonly DateOnly Monday = new(2025, 7, 14);

    // A container at 100,000 pays from 2.2 t of LCL at 40,000 a ton and 12,000 a shipment; 35,000 a shipment to clear it.
    private static readonly Dictionary<string, Lane> Lanes = new() { ["v"] = new(12_000, 40_000, 100_000, Domestic: 35_000) };

    private static OpenCargo Open(string line, double kg, int ready, int? needed = null, double? sea = 21, int late = 0) => new(
        "PO", line, "x", "1", "v", kg / 100, kg, kg / 2, kg * 200, AsOf.AddDays(-90), Monday.AddDays(7 * ready - late), needed is int n ? Monday.AddDays(7 * n + 21) : null, sea);

    private static string Show(OpenCargoLine o) => $"{o.POLINE} {o.State} {o.ShipWeek}";

    [Fact]
    public void What_is_on_order_already_fills_the_container_before_lines_due_later_do()
    {
        // 1 t is due a week. Alone, it draws the coming weeks in; with 17 t waiting to be loaded, the container is full, and one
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
        Assert.Equal(("1 Load 0", 18_000.0, 1L), (Show(loaded), loaded.WeekKg!.Value, loaded.WeekContainers!.Value));
        Assert.Equal((loaded.WeekKg, loaded.WeekFreight), (now.WeekKg, now.WeekFreight)); // one sailing
    }

    [Fact]
    public void Goods_ready_wait_for_a_fuller_container_but_not_past_their_need_nor_the_weeks_allowed()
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
    public void A_line_sails_when_the_vendor_has_it_ready_so_a_slow_one_is_ordered_before_a_fast_one_for_the_same_container()
    {
        // Each needs 3 t in week 4; the slow one takes 4 weeks to be ready, the fast none.
        SeaPlanItem Due(string name, int ready) => Item(name, 0, 0, 0, safety: 0) with { NowQty = 30, ReadyWeeks = ready };
        ConsolidationPlan plan = Consolidation.Plan([Due("slow", 4), Due("fast", 0)], [], Lanes, AsOf, new ConsolidationSettings());
        Assert.Equal(["fast 0 0", "slow 0 4"], plan.Lines.Select(l => $"{l.ITEMNUM} {l.OrderWeek} {l.ShipWeek}").Order());
        Assert.All(plan.Lines, l => Assert.Equal((3_000.0, Monday.AddDays(7 * (int)l.ShipWeek)), (l.WeekKg!.Value, l.ShipWeekStart))); // apart
        Assert.Equal((0, 0, -1, 1), (Consolidation.WeekOf(Monday, AsOf), Consolidation.WeekOf(AsOf.AddDays(2), AsOf), Consolidation.WeekOf(Monday.AddDays(-1), AsOf), Consolidation.WeekOf(AsOf.AddDays(3), AsOf)));
    }

    private static SmartOrder Mrp(string item, string vendor, string mode, long quantity) => new(
        item, "1", vendor, mode, mode == "Vessel" ? "Sea" : "Bridge", quantity, 60, AsOf.AddDays(60), AsOf.AddDays(10), "N", null, null, "Steady Demand", "Active",
        0, 0, 0, 0, 0, 1, null, "P", AsOf);

    [Fact]
    public void The_consolidations_line_takes_the_place_of_MRPs_by_sea_and_says_why_it_brings_some_early()
    {
        // Item a: 1 t due now and the coming weeks early; b is first ordered in week 2; c is not consolidated.
        SeaPlanItem[] items = [Item("a", 40, 10, 10), Item("b", 70, 0, 10, safety: 20)];
        ConsolidationPlan plan = Consolidation.Plan(items, [Open("1", 2_000, 0)], Lanes, AsOf, new ConsolidationSettings());
        // Cut b's lines to the weeks after this one, whatever the solver brought early.
        plan = plan with { Lines = [.. plan.Lines.Where(l => l.ITEMNUM == "a" || l.DueWeek > 1).Select(l => l.ITEMNUM == "a" ? l : l with { OrderWeek = l.DueWeek, ShipWeek = l.DueWeek })] };
        SmartOrder[] mrp = [Mrp("a", "other", "Vessel", 10), Mrp("a", "v", "Courier", 2), Mrp("b", "v", "Vessel", 7), Mrp("c", "v", "Vessel", 3)];

        IQueryable<ProposedOrder> query = ProposedOrders.FromMrp(mrp.AsPolarsQueryable(), ProposedOrders.Items(plan, AsOf).AsPolarsQueryable());
        string explained = query.Explain();
        Assert.True(explained.StartsWith("[Query Plan - 100% Native Pushdown]"), explained);
        long now = plan.Lines.Where(l => l is { ITEMNUM: "a", OrderWeek: 0 }).Sum(l => l.OrderQty);
        Assert.Equal(
            [$"a Vessel 10 {(FormattableString)$"consolidation: {now} now, from v"}", "a Courier 2 ", "b Vessel 7 consolidation: none now, first order in the week of 2025-08-04, from v", "c Vessel 3 "],
            query.ToList().Select(o => $"{o.ITEMNUM} {o.TransportMode} {o.OrderQty} {o.ReplacedBy}"));

        Dictionary<(string, string), MrpOrder> figures = new[] { "a", "b" }.ToDictionary(i => (i, "1"), i => new MrpOrder(
            "1", i, 1, "Vessel", 21, null, "P", "ROD", null, null, 40, 5, "Steady Demand", "Active", null, 30, 20, 20, 10, 10, "Smart", null, AsOf));
        ProposedOrder line = Assert.Single(ProposedOrders.FromConsolidation(plan, items.Select(i => i.Item), figures, mrp, Lanes, AsOf));
        Assert.Equal(("a", "v", "Vessel", ProposedOrders.Consolidated, now, 10L, now - 10), (line.ITEMNUM, line.VendorCode, line.TransportMode, line.Source, line.OrderQty, line.DueQty, line.EarlyQty));
        Assert.True(line.EarlyQty > 0 && line.ReplacedBy == null);
        Assert.Equal((AsOf.AddDays(21), AsOf.AddDays(10), "N", "ROD"), (line.ArrivalDate, line.NeedDate, line.InTime, line.ITEMDESC));
        Assert.Equal((Monday, 100.0, 1L, 2_200.0), (line.ShipWeekStart, line.UnitKg, line.SailingContainers, line.ContainerFromKg!.Value));
        Assert.StartsWith($"10 due now, {now - 10} advanced (due the weeks of 2025-07-21 to ", line.Why);
        Assert.Contains("not due to a shortage; sailing in the week of 2025-07-14: ", line.Why);
        Assert.Contains("with 2.0 t already on order, 1 x 20GP, ", line.Why);
    }

    [Fact]
    public void The_sailings_loaded_as_planned_cost_what_the_plan_says_and_loaded_otherwise_what_that_costs()
    {
        // 2 t ready now and 1 t overdue too long to count on; 1 t of a new item is due a week.
        ConsolidationPlan plan = Consolidation.Plan(
            [Item("a", 40, 10, 10)], [Open("1", 2_000, 0, needed: 1), Open("stuck", 1_000, 0, late: 32)], Lanes, AsOf, new ConsolidationSettings());
        List<LoadLine> cargo = Loading.Of(plan.Lines, plan.Open, AsOf);
        Lane lane = Assert.Single(plan.Lanes).ToLane();
        Assert.Equal(Lanes["v"], lane);

        List<Sailing> planned = Loading.Sailings(cargo, l => l.Planned, lane, AsOf);
        Assert.Equal(
            plan.Lines.Select(l => (l.ShipWeekStart, l.WeekContainers, l.WeekKg, l.WeekFreight)).Concat(plan.Open.Where(o => o.ShipWeek != null).Select(o => (o.ShipWeekStart!.Value, o.WeekContainers, o.WeekKg, o.WeekFreight)))
                .Distinct().Order(),
            planned.Select(s => (s.Start, (long?)s.Containers, (double?)s.Kg, (double?)s.Freight)));

        LoadLine first = cargo.Single(l => l.POLINE == "1"), stuck = cargo.Single(l => l.POLINE == "stuck");
        Assert.Equal((0, 1, 0), (first.Ready, first.InTime, first.Planned));
        Assert.Equal((null, (int?)null), (stuck.Planned, stuck.InTime)); // nothing waits for it
        Assert.All(cargo.Where(l => l.PONUM == null), l => Assert.True(l.Planned <= l.InTime));

        // The vendor has the overdue one after all: a ton in a container that is paid for already costs nothing.
        Sailing with = Loading.Sailings([first, stuck], l => 0, lane, AsOf).Single(), without = Loading.Sailings([first, stuck], l => l.Planned, lane, AsOf).Single();
        Assert.Equal((1, 3_000L, 135_000.0, 0L), (with.Containers, with.Kg, with.Freight, with.LclKg));
        Assert.Equal((0, 2_000L, 127_000.0, 2_000L), (without.Containers, without.Kg, without.Freight, without.LclKg)); // below 2.2 t, LCL
        Assert.Equal(3.0 / 18, with.Fill, 6);
        Assert.Empty(Loading.Sailings([first], _ => null, lane, AsOf));
    }

    private static QMS.Core.Decisions.LoadingAgreement Agreed(string line, int? week) => new("PO", line, week is int w ? Monday.AddDays(7 * w) : null, "planner", DateTime.UnixEpoch);

    [Fact]
    public void What_is_settled_with_the_vendor_is_kept_and_the_rest_planned_around_it()
    {
        // Left alone, line 1 waits for the big one of week 2, and the overdue one is not counted on.
        OpenCargo[] open = [Open("1", 1_000, 0), Open("big", 6_000, 2), Open("stuck", 1_000, 0, late: 32)];
        List<string> Loads(params QMS.Core.Decisions.LoadingAgreement[] agreed) =>
            [.. Consolidation.Plan([], open, Lanes, AsOf, new ConsolidationSettings(Horizon: 4, Agreed: agreed)).Open.OrderBy(o => o.POLINE, StringComparer.Ordinal).Select(Show)];
        Assert.Equal(["1 Wait 2", "big NotReady 2", "stuck Stuck "], Loads());
        Assert.Equal(["1 Load 0", "big NotReady 2", "stuck Load 0"], Loads(Agreed("1", 0), Agreed("stuck", 0)));
        Assert.Equal(["1 Held ", "big Wait 6", "stuck Stuck "], Loads(Agreed("1", null), Agreed("big", 6))); // past the weeks planned
        Assert.Equal(["1 Wait 2", "big NotReady 2", "stuck Stuck "], Loads(Agreed("1", -1), Agreed("stuck", -1))); // its week has passed

        // Agreed for the last week a loading may be settled for: the plan takes 53 sailings, the rest planned as without it.
        System.Diagnostics.Stopwatch took = System.Diagnostics.Stopwatch.StartNew();
        Assert.Equal(["1 Load 0", "big Wait 52", "stuck Stuck "], Loads(Agreed("big", QMS.Core.Decisions.LoadingDesk.MostWeeks)));
        Assert.True(took.Elapsed < TimeSpan.FromSeconds(10), $"{took.Elapsed}");
    }

    [Fact]
    public void The_cargo_to_order_is_what_planners_decided_and_is_planned_again_at_that()
    {
        static LoadLine New(string item, int due, double quantity, int planned) =>
            new($"new|{item}|1|{due}", "v", null, null, item, "1", quantity, quantity * 100, quantity * 50, quantity * 20_000, Monday, 0, due, planned, "Due");
        LoadLine[] cargo = [New("a", 0, 10, 0), New("a", 3, 20, 0), New("b", 0, 5, 0), New("c", 2, 5, 2)];
        string[] As(long a, long b) => [.. Loading.Decided(cargo, new Dictionary<(string, string, string), long> { [("a", "1", "v")] = a, [("b", "1", "v")] = b, [("c", "1", "v")] = 99 })
            .Select(l => $"{l.ITEMNUM}{l.InTime} {l.Quantity} {l.Kg}")];
        Assert.Equal(["a0 10 1000", "a3 2 200", "b0 5 500", "c2 5 500"], As(12, 5)); // the early cut first; c is not ordered yet
        Assert.Equal(["a0 14 1400", "a3 20 2000", "c2 5 500"], As(34, 0));

        // Half a ton of a brought early for the container: with b's container gone it waits, unless the planner keeps it.
        LaneRow lane = new("v", 12_000, 40_000, 100_000, 18_000, 28_000, 35_000, AsOf, 300, 0.05, 52, 2, 5);
        LoadLine[] split = [New("a", 3, 5, 0), New("c", 3, 30, 3)];
        Dictionary<string, int> found = Loading.Replan(split, l => l.Planned, _ => false, lane), kept = Loading.Replan(split, l => l.Planned, l => l.ITEMNUM == "a", lane);
        Assert.Single(found.Values.Distinct()); // one shipment
        Assert.Equal(0, kept["new|a|1|3"]);
        Assert.DoesNotContain("new|a|1|3", Loading.Replan(split, l => l.ITEMNUM == "a" ? null : l.Planned, _ => false, lane).Keys);
        Assert.Throws<InvalidOperationException>(() => Loading.Replan(split, l => l.Planned, _ => false, lane with { Sailings = null }));
    }
}
