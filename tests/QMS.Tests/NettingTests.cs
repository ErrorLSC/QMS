using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.Runs;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class NettingTests : IDisposable
{
    private static readonly DateOnly AsOf = new(2025, 7, 18); // a Friday: forecast week 1 begins Monday 21 July

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"qms-netting-{Guid.NewGuid():N}");

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
    }

    private static DateOnly Week(int step) => new DateOnly(2025, 7, 14).AddDays(7 * step);

    private static OrderLine Order(string number, DateOnly wanted, double quantity, string item = "a") => new(item, "1", AsOf.AddDays(-9), wanted, quantity, "o", number);

    private static readonly IQueryable<DemandLine> History = new DemandLine[] { new("a", "1", AsOf.AddDays(-30), 1), new("old", "1", AsOf.AddDays(-90), 1) }.AsPolarsQueryable();

    /// <summary>The orders consume the forecast (by week), and what is left is netted against the commitment (by week).</summary>
    private static (NetForecast Net, Netting.Result Netted) Net(
        OrderLine[] orders, (int Step, double Quantity)[] forecast, (int Step, double Quantity)[] before, Replacement[]? replaced = null, string committed = "a")
    {
        IQueryable<Replacement> replacements = (replaced ?? []).AsPolarsQueryable();
        NetForecast net = ForecastConsumption.Of(
            orders.AsPolarsQueryable(), History, replacements,
            forecast.Select(f => new ForecastWeek("a", "1", "m", f.Step, f.Quantity)).ToArray().AsPolarsQueryable(), AsOf);
        return (net, Netting.Of(
            net, before.Select(c => new Commitment(committed, "1", Week(c.Step), c.Quantity)).ToArray().AsPolarsQueryable(), orders.AsPolarsQueryable(), History, replacements,
            AsOf, 26));
    }

    private static string Show(NettedWeek w) => FormattableString.Invariant(
        $"W{w.Step} O{w.Orders} F{w.Forecast} N{w.NetForecast} R{w.PreviousRtf}: {w.ComOrder} {w.NewOrder} {w.UnfOrder} | {w.ComFcst} {w.NewFcst}");

    [Theory]
    // Orders, forecast, commitment: COM_ORDER, NEW_ORDER, UNF_ORDER, COM_FCST, NEW_FCST.
    [InlineData(150, 100, 0, 0, 100, 50, 0, 0)]
    [InlineData(100, 150, 0, 0, 100, 0, 0, 50)]
    [InlineData(100, 0, 150, 100, 0, 0, 0, 0)]
    [InlineData(150, 0, 100, 100, 0, 50, 0, 0)]
    [InlineData(0, 100, 150, 0, 0, 0, 100, 0)]
    [InlineData(0, 150, 100, 0, 0, 0, 100, 50)]
    [InlineData(200, 150, 100, 100, 50, 50, 0, 0)]
    [InlineData(100, 200, 150, 100, 0, 0, 50, 50)]
    [InlineData(150, 100, 200, 150, 0, 0, 0, 0)]
    [InlineData(150, 200, 100, 100, 50, 0, 0, 50)]
    [InlineData(200, 100, 150, 150, 0, 50, 0, 0)]
    [InlineData(100, 150, 200, 100, 0, 0, 50, 0)]
    public void In_one_week_every_pattern_is_told_apart_by_the_same_rule(
        double orders, double forecast, double before, double comOrder, double newOrder, double unfOrder, double comFcst, double newFcst)
    {
        // The week's orders as one line, and as two: the classes are the same.
        foreach (OrderLine[] lines in new OrderLine[][]
            { [Order("1", Week(1).AddDays(2), orders)], [Order("1", Week(1).AddDays(2), orders * 0.3), Order("2", Week(1).AddDays(3), orders * 0.7)] })
        {
            NettedWeek week = Assert.Single(Net(lines, [(1, forecast)], [(1, before)]).Netted.Weeks);
            Assert.Equal((comOrder, newOrder, unfOrder, comFcst, newFcst), (week.ComOrder, week.NewOrder, week.UnfOrder, week.ComFcst, week.NewFcst));
        }
    }

    [Fact]
    public void An_order_takes_the_commitment_of_the_weeks_whose_forecast_it_consumed()
    {
        // Wanted in week 5, it consumes the forecast of weeks 5 and 4, which the plan before committed: no new demand.
        Assert.Equal(["W4 O0 F6 N0 R6: 0 0 0 | 0 0", "W5 O10 F4 N0 R4: 10 0 0 | 0 0"], Net([Order("1", Week(5), 10)], [(4, 6), (5, 4)], [(4, 6), (5, 4)]).Netted.Weeks.Select(Show));
        // Known to the plan before, which committed it whole in its own week: still committed.
        Assert.Equal(["W4 O0 F6 N0 R0: 0 0 0 | 0 0", "W5 O10 F4 N0 R10: 10 0 0 | 0 0"], Net([Order("1", Week(5), 10)], [(4, 6), (5, 4)], [(5, 10)]).Netted.Weeks.Select(Show));
        // The commitment of a week whose forecast it did not need is left to that forecast.
        Assert.Equal(["W4 O0 F6 N6 R6: 0 0 0 | 6 0", "W5 O4 F4 N0 R1: 1 3 0 | 0 0"], Net([Order("1", Week(5), 4)], [(4, 6), (5, 4)], [(4, 6), (5, 1)]).Netted.Weeks.Select(Show));
    }

    [Fact]
    public void An_order_of_the_as_ofs_week_takes_what_the_orders_before_it_left_of_that_weeks_commitment()
    {
        // Committed 5 to this week, 3 of it had by an order wanted Wednesday; 4 wanted Saturday: 2 of them committed.
        var (_, netted) = Net([Order("1", new(2025, 7, 16), 3), Order("2", new(2025, 7, 19), 4)], [(1, 1)], [(0, 5)]);
        Assert.Equal(["W1 O4 F1 N0 R0: 2 0 2 | 0 0"], netted.Weeks.Select(Show));
        Assert.Equal(["order o|2 COM_ORDER 2", "order o|2 UNF_ORDER 2"], netted.Demand.Select(d => FormattableString.Invariant($"{d.DemandKind} {d.DemandRef} {d.DemandClass} {d.Quantity}")));
    }

    [Fact]
    public void What_was_committed_to_a_replaced_item_is_its_replacements() =>
        Assert.Equal(["W2 O0 F5 N5 R3: 0 0 0 | 3 2"], Net([], [(2, 5)], [(2, 3)], [new("old", "a", "1", "Y")], "old").Netted.Weeks.Select(Show));

    /// <summary>The unforeseen orders last.</summary>
    private static readonly NettingParams UnforeseenLast = new() { Priority = [Netting.ComOrder, Netting.ComFcst, Netting.NewOrder, Netting.NewFcst, Netting.UnfOrder] };

    private static List<string> Pegs(
        OrderLine[] orders, (int, double)[] forecast, (int, double)[] before, double onHand, (DateOnly Day, double Quantity)[] lines, long? lead, double safety = 0,
        NettingParams? netting = null, IReadOnlyList<OrderPriority>? ranks = null, List<Preempted>? preempted = null)
    {
        var (net, netted) = Net(orders, forecast, before);
        EtaRow[] etas = [.. lines.Select((l, i) => new EtaRow("a", "1", $"PO{i + 1}", "10", "v1", "Vessel", l.Quantity, l.Day, "", null, null, null, 1, "Y", "N"))];
        using DataFrame pegs = Pegging.ByPriority(
            net, new ItemSafety[] { new("a", "1", 0.85, safety, safety, AsOf) }.AsPolarsQueryable(), new OnHand[] { new("a", "1", onHand, onHand) }.AsPolarsQueryable(),
            etas.AsPolarsQueryable(), Array.Empty<SmartOrder>().AsPolarsQueryable(), History, Array.Empty<Replacement>().AsPolarsQueryable(), AsOf, netted.Demand,
            new Dictionary<(string, string), long?> { [("a", "1")] = lead }, netting, ranks, preempted);
        return [.. pegs.AsQueryable<Peg>().ToList().Where(p => p.DemandKind != "").Select(p => FormattableString.Invariant(
            $"{p.DemandKind} {p.DemandRef} <- {p.SupplyKind} {p.SupplyRef} {p.Quantity}{(p.DaysLate > 0 ? $" late {p.DaysLate}" : "")}")).Order(StringComparer.Ordinal)];
    }

    [Fact]
    public void Within_the_lead_time_an_order_of_higher_priority_takes_the_supply_and_the_one_it_takes_from_is_told()
    {
        // 5 on hand, a PO line of 5 in week 13; two orders of 5, the second wanted a week later but urgent.
        OrderLine[] orders = [Order("1", Week(2), 5), Order("2", Week(3), 5)];
        List<string> Run(NettingParams? netting, IReadOnlyList<OrderPriority> ranks, List<Preempted>? preempted = null) =>
            Pegs(orders, [], [], 5, [(Week(13), 5)], 87, netting: netting, ranks: ranks, preempted: preempted);
        string[] byDate = ["order o|1 <- on_hand  5", "order o|2 <- po_line PO1|10 5 late 70"], urgentFirst = ["order o|1 <- po_line PO1|10 5 late 77", "order o|2 <- on_hand  5"];
        OrderPriority[] urgent = [new("1", "o|2", 1, null)];

        // By default the netting class alone decides: as by date, whatever the order's priority.
        Assert.Equal(byDate, Run(null, urgent));
        NettingParams byOrder = new() { Demand = new() { Sequence = [DemandPriorityParams.Order, DemandPriorityParams.Commitment] } };
        List<Preempted> told = [];
        Assert.Equal(urgentFirst, Run(byOrder, urgent, told));
        Assert.Equal([new Preempted("a", "1", "o|1")], told);

        // A line without a priority comes after one with any: the first, of priority 9, is served before the second, of none.
        Assert.Equal(byDate, Run(byOrder, [new("1", "o|1", 9, null)]));

        // The customer's type, as the planners rank it.
        NettingParams byCustomer = new() { Demand = new() { Sequence = [DemandPriorityParams.Customer], CustomerRanks = [new("key", 1), new("dealer", 5)] } };
        Assert.Equal(urgentFirst, Run(byCustomer, [new("1", "o|1", null, "dealer"), new("1", "o|2", null, "key")]));
        Assert.Equal(byDate, Run(byCustomer, [new("1", "o|1", null, "dealer"), new("1", "o|2", null, "unranked")]));

        // Which key first is the settings': the customer's type before the order's own priority, and the other way round.
        OrderPriority[] mixed = [new("1", "o|1", 1, "dealer"), new("1", "o|2", 5, "key")];
        Assert.Equal(urgentFirst, Run(new() { Demand = byCustomer.Demand with { Sequence = [DemandPriorityParams.Customer, DemandPriorityParams.Order] } }, mixed));
        Assert.Equal(byDate, Run(new() { Demand = byCustomer.Demand with { Sequence = [DemandPriorityParams.Order, DemandPriorityParams.Customer] } }, mixed));
    }

    [Fact]
    public void An_order_served_after_one_of_higher_priority_says_so_among_its_causes()
    {
        Peg late = new("a", "1", Pegging.Order, "o|1", Week(2), Pegging.PoLine, "PO1|10", "v1", Week(13), 5, 77);
        var (symptoms, causes) = Pegging.Exceptions([late], new HashSet<string>(), null, null, [new Preempted("a", "1", "o|1")]);
        Assert.Equal("a|1|OrderLate|o|1", Assert.Single(symptoms).ExceptionId);
        Assert.Equal([PlanExceptions.SupplyLate, PlanExceptions.Preempted], causes.Select(c => c.CauseCode));
        Assert.Equal((PlanExceptions.OrderLineObject, "o-1"), (causes[1].ObjectKind, causes[1].ObjectRef));
    }

    [Fact]
    public void The_sequence_names_each_key_once()
    {
        Assert.Equal(["commitment"], QmsConfig.Parse("").NettingParams.Demand.Sequence);
        Assert.Equal(["order", "customer", "commitment"], QmsConfig.Parse("[demand_priority]\nsequence = [\"order\", \"customer\", \"commitment\"]\n").NettingParams.Demand.Sequence);
        Assert.Contains("\"urgency\"", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[demand_priority]\nsequence = [\"urgency\"]\n")).Message);
        Assert.Contains("twice", Assert.Throws<InvalidDataException>(() => QmsConfig.Parse("[demand_priority]\nsequence = [\"order\", \"order\"]\n")).Message);
    }

    [Fact]
    public void In_short_supply_the_forecast_committed_before_is_kept_and_the_order_never_foreseen_waits()
    {
        // 5 on hand; an unforeseen order of 4 wanted Saturday, week 2's forecast of 5 committed before; a PO line in week 4.
        OrderLine[] order = [Order("1", new(2025, 7, 19), 4)];
        Assert.Equal(["forecast W02 <- on_hand  5", "order o|1 <- po_line PO1|10 4 late 23"], Pegs(order, [(2, 5)], [(2, 5)], 5, [(Week(4), 4)], 60));
        // Not needed within the lead time, the forecast can still be bought: the order has the stock.
        Assert.Equal(["forecast W02 <- on_hand  1", "forecast W02 <- po_line PO1|10 4 late 14", "order o|1 <- on_hand  4"], Pegs(order, [(2, 5)], [(2, 5)], 5, [(Week(4), 4)], 7));
    }

    [Fact]
    public void An_order_never_foreseen_goes_before_new_forecast_unless_the_priority_says_otherwise()
    {
        // 5 on hand for an unforeseen order of 4 and week 2's forecast of 5, nothing committed before: by default the order has it.
        List<string> Unforeseen(NettingParams? netting) => Pegs([Order("1", new(2025, 7, 19), 4)], [(2, 5)], [], 5, [(Week(4), 4)], 60, netting: netting);
        Assert.Equal(["forecast W02 <- on_hand  1", "forecast W02 <- po_line PO1|10 4 late 14", "order o|1 <- on_hand  4"], Unforeseen(null));
        Assert.Equal(["forecast W02 <- on_hand  5", "order o|1 <- po_line PO1|10 4 late 23"], Unforeseen(UnforeseenLast));
    }

    [Fact]
    public void A_commitment_met_in_time_by_a_later_supply_leaves_the_stock_to_the_order()
    {
        // The order is new within the forecast. Week 4's 5, committed before, come by PO line in time: week 5's new forecast is what falls short.
        Assert.Equal(
            ["forecast W04 <- on_hand  1", "forecast W04 <- po_line PO1|10 4", "forecast W05 <- po_line PO1|10 1", "forecast W05 <-   2", "order o|1 <- on_hand  4"],
            Pegs([Order("1", new(2025, 7, 19), 4)], [(1, 4), (4, 5), (5, 3)], [(4, 5)], 5, [(Week(3), 5)], 60)
                .OrderBy(p => p.StartsWith("order") ? 1 : 0).ThenBy(p => p.Contains("W05") ? 1 : 0).ThenBy(p => p.Contains("<-  ") ? 1 : 0));
    }

    [Fact]
    public void An_order_promised_in_two_parts_keeps_both()
    {
        // The forecast 0.2 a week: the order of 1 in week 3 consumes weeks 1 to 3 and 0.4 of it is unforeseen, which waits for the later PO line.
        Assert.Equal(
            ["forecast W04 <- po_line PO1|10 0.2", "forecast W05 <- po_line PO1|10 0.2", "order o|1 <- po_line PO1|10 0.6", "order o|1 <- po_line PO2|10 0.4 late 70"],
            Pegs([Order("1", Week(3), 1)], [.. Enumerable.Range(1, 5).Select(s => (s, 0.2))], [], 0, [(Week(2), 1), (Week(13), 3)], 87, netting: UnforeseenLast));
    }

    [Fact]
    public void A_commitment_stored_to_the_millionth_leaves_no_class_smaller()
    {
        // As the plan before stored it: the forecast's last digits (0.19704801334) are not in it, and are not new demand.
        double week = 0.19704801334118754;
        (int, double)[] forecast = [.. Enumerable.Range(1, 5).Select(s => (s, week))], before = [(3, 0.788192), (4, 0.197048), (5, 0.01476)];
        Assert.Equal(
            ["forecast W04 <- po_line PO1|10 0.197048", "forecast W05 <- po_line PO1|10 0.01476", "forecast W05 <- po_line PO2|10 0.182288 late 56",
                "order o|1 <- po_line PO1|10 0.788192", "order o|1 <- po_line PO2|10 0.211808 late 70"],
            Pegs([Order("1", Week(3), 1)], forecast, before, 0, [(Week(2), 1), (Week(13), 3)], 87));
    }

    [Fact]
    public void Promises_lose_no_quantity_serve_supply_once_and_are_as_by_date_where_nothing_is_short()
    {
        Random random = new(7);
        for (int run = 0; run < 25; run++)
        {
            OrderLine[] orders = [.. Enumerable.Range(1, 4).Select(i => Order($"{i}", AsOf.AddDays(random.Next(1, 60)), random.Next(1, 9) + random.NextDouble()))];
            (int, double)[] forecast = [.. Enumerable.Range(1, 8).Select(s => (s, random.Next(0, 6) * 0.19704801334118754 * 5))], before = [.. Enumerable.Range(0, 9).Select(s => (s, Math.Round(random.Next(0, 6) * 0.19704801334118754 * 5, 6)))];
            var (net, netted) = Net(orders, forecast, before);
            EtaRow[] etas = [.. Enumerable.Range(1, 4).Select(i => new EtaRow("a", "1", $"PO{i}", "10", "v1", "Vessel", random.Next(1, 12), AsOf.AddDays(random.Next(0, 60)), "", null, null, null, 1, "Y", "N"))];
            double onHand = random.Next(0, 12);
            IQueryable<OnHand> stock = new OnHand[] { new("a", "1", onHand, onHand) }.AsPolarsQueryable();
            IQueryable<ItemSafety> safety = new ItemSafety[] { new("a", "1", 0.85, 3, 3, AsOf) }.AsPolarsQueryable();
            IQueryable<SmartOrder> planned = Array.Empty<SmartOrder>().AsPolarsQueryable();
            IQueryable<Replacement> none = Array.Empty<Replacement>().AsPolarsQueryable();
            using DataFrame frame = Pegging.ByPriority(net, safety, stock, etas.AsPolarsQueryable(), planned, History, none, AsOf, netted.Demand, new Dictionary<(string, string), long?>());
            List<Peg> pegs = frame.AsQueryable<Peg>().ToList();
            List<Peg> byDate = Pegging.Of(net, safety, stock, etas.AsPolarsQueryable(), planned, History, none, AsOf).ToList();

            Dictionary<string, double> By(List<Peg> all, Func<Peg, string> key) => all.Where(p => key(p) != "").GroupBy(key).ToDictionary(g => g.Key, g => g.Sum(p => p.Quantity));
            void Same(Dictionary<string, double> a, Dictionary<string, double> b)
            {
                Assert.Equal(a.Keys.Order(), b.Keys.Order());
                Assert.All(a, x => Assert.Equal(x.Value, b[x.Key], 1e-5));
            }

            Func<Peg, string> demand = p => p.DemandKind + p.DemandRef, supply = p => p.SupplyKind + p.SupplyRef;
            Same(By(byDate, demand), By(pegs, demand));
            Same(By(byDate, supply), By(pegs, supply));
            Assert.Equal(pegs.Count, pegs.Select(p => (demand(p), supply(p))).Distinct().Count()); // the table's key

            // The first class has in time all it could have were it alone.
            double InTime(List<Peg> all) => all.Where(p => p.DemandKind == Pegging.Order && p.DaysLate == 0 && p.SupplyKind != "").Sum(p => p.Quantity);
            if (byDate.All(p => p.DemandKind is "" or Pegging.Safety || (p.SupplyKind != "" && p.DaysLate == 0))) Assert.Equal(byDate, pegs);
            NetForecast alone = net with { Weeks = Array.Empty<ForecastWeek>().AsPolarsQueryable() };
            if (netted.Demand.Where(d => d.DemandKind == Pegging.Order).All(d => d.DemandClass == Netting.ComOrder))
                Assert.Equal(InTime(Pegging.Of(alone, safety, stock, etas.AsPolarsQueryable(), planned, History, none, AsOf).ToList()), InTime(pegs), 1e-4);
        }
    }

    [Fact]
    public void The_plan_before_is_the_newest_published_before_the_as_of_never_its_own_day_or_a_draft()
    {
        PlanLake lake = new(_root);
        using RawTables none = new();
        void Write(DateOnly day, double rtf, bool publish)
        {
            using DataFrame rows = DataFrame.From<RtfWeek>([new("a", "1", Week(1), 1, 9, 0, 9, 9, 0, 0, 0, 9, 0, null, 0, rtf, 0, 0)]);
            lake.WriteDraft(ReturnToForecast.Name, rows, day, rows);
            if (publish) lake.Publish(ReturnToForecast.Name, day);
        }
        double? Before(DateOnly day, string branch = PlanLake.Draft)
        {
            using Sources source = new(new LakeStore(lake, none, day, branch));
            return source.Commitments().ToList().SingleOrDefault()?.Rtf;
        }

        Assert.Null(Before(AsOf));
        Write(AsOf.AddDays(-7), 4, publish: true);
        Write(AsOf, 8, publish: true);
        Write(AsOf.AddDays(-1), 6, publish: false);

        Assert.Equal(4.0, Before(AsOf));
        Assert.Equal(4.0, Before(AsOf, "scenario-1"));
        Assert.Equal(8.0, Before(AsOf.AddDays(3)));
        Assert.Null(Before(AsOf.AddDays(-7)));
    }
}
