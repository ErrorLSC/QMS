using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Eta;

namespace QMS.Tests;

public sealed class ReturnToForecastTests
{
    private static readonly DateOnly AsOf = new(2025, 7, 18); // a Friday: forecast week 1 begins Monday 21 July

    private static Peg Peg(string kind, string demand, DateOnly need, string supply, string supplyRef, DateOnly? there, double quantity, string item = "a") =>
        new(item, "1", kind, demand, need, supply, supplyRef, supply == "" ? "" : "v1", there, quantity,
            there is DateOnly d ? Math.Max(0, d.DayNumber - need.DayNumber) : null);

    private static DateOnly Week(int step) => new DateOnly(2025, 7, 14).AddDays(7 * step);

    // Item a, planned by a lead time of 21 days (needed after 8 August, a later order buys it); b has no route to take.
    private static readonly Peg[] Pegs =
    [
        Peg(Pegging.Allocated, "", AsOf, Pegging.OnHandSupply, "", AsOf, 3), // not the customers' demand
        Peg(Pegging.Order, "o|2", new(2025, 7, 19), Pegging.OnHandSupply, "", AsOf, 1), // wanted in the as-of's week: week 1
        Peg(Pegging.Order, "o|1", new(2025, 7, 23), Pegging.OnHandSupply, "", AsOf, 4),
        Peg(Pegging.Forecast, "W01", Week(1), Pegging.OnHandSupply, "", AsOf, 1),
        Peg(Pegging.Forecast, "W01", Week(1), Pegging.PoLine, "PO1|10", new(2025, 7, 28), 1),
        Peg(Pegging.Forecast, "W02", Week(2), Pegging.PoLine, "PO1|10", new(2025, 7, 28), 5),
        Peg(Pegging.Forecast, "W03", Week(3), Pegging.Planned, "v2|Courier", Week(3), 3),
        Peg(Pegging.Forecast, "W03", Week(3), "", "", null, 3),
        Peg(Pegging.Forecast, "W05", Week(5), "", "", null, 6),
        Peg(Pegging.Order, "o|9", Week(30), "", "", null, 2), // beyond the horizon
        Peg(Pegging.Safety, "", AsOf, "", "", null, 8),
        Peg(Pegging.Forecast, "W05", Week(5), "", "", null, 2, "b"),
    ];

    private static NetForecast Net()
    {
        ForecastWeek[] weeks =
        [
            new("a", "1", "m", 1, 2), new("a", "1", "m", 2, 5), new("a", "1", "m", 3, 6), new("a", "1", "m", 4, 0), new("a", "1", "m", 5, 6),
            new("b", "1", "m", 5, 2),
        ];
        Consumption[] consumed =
        [
            new("a", "1", "o", "1", new(2025, 7, 23), 1, 1, 4), new("a", "1", "o", "2", new(2025, 7, 19), 1, 1, 1),
            new("a", "1", "o", "9", Week(30), 30, null, 2),
        ];
        return new(weeks.AsPolarsQueryable(), consumed, new HashSet<(string, string)>(), [], weeks.AsPolarsQueryable());
    }

    private static string Show(RtfWeek w) => FormattableString.Invariant(
        $"{w.ITEMNUM} {w.WeekStart:MM-dd} W{w.Step}: F{w.Forecast} O{w.Orders} N{w.NetForecast} D{w.Demand} | oh{w.OnHand} po{w.PoLine} pl{w.Planned} fu{w.Future} | late{w.Late}{(w.LateUntil is DateOnly d ? $"@{d:MM-dd}" : "")} short{w.Short} | rtf{w.Rtf} gap{w.Gap} {w.GapValue}");

    [Fact]
    public void A_weeks_orders_and_net_forecast_are_committed_in_time_or_by_a_later_order_and_the_rest_is_the_gap()
    {
        IQueryable<RtfWeek> query = ReturnToForecast.Of(
            Pegs.AsPolarsQueryable(), Net(), new ItemLead[] { new("a", "1", 21), new("b", "1", null) }.AsPolarsQueryable(),
            new ItemCost[] { new("a", 10) }.AsPolarsQueryable(), AsOf, 26);
        string plan = query.Explain();
        Assert.True(plan.StartsWith("[Query Plan - 100% Native Pushdown]"), plan);

        List<RtfWeek> weeks = query.ToList();
        Assert.Equal(
        [
            "a 07-21 W1: F7 O5 N2 D7 | oh6 po0 pl0 fu0 | late1@07-28 short0 | rtf6 gap1 10",
            "a 07-28 W2: F5 O0 N5 D5 | oh0 po5 pl0 fu0 | late0 short0 | rtf5 gap0 0",
            "a 08-04 W3: F6 O0 N6 D6 | oh0 po0 pl3 fu0 | late0 short3 | rtf3 gap3 30",
            "a 08-18 W5: F6 O0 N6 D6 | oh0 po0 pl0 fu6 | late0 short0 | rtf6 gap0 0", // needed beyond the lead time: a later order
            "b 08-18 W5: F2 O0 N2 D2 | oh0 po0 pl0 fu0 | late0 short2 | rtf0 gap2 0", // no route, no later order; no cost
        ], weeks.Select(Show));
        Assert.All(weeks, w => Assert.Equal(w.Demand, w.Rtf + w.Gap, 6));
    }

    [Fact]
    public void Without_lead_times_nothing_is_committed_to_later_orders()
    {
        RtfWeek week5 = ReturnToForecast.Of(
            Pegs.AsPolarsQueryable(), Net(), Array.Empty<ItemLead>().AsPolarsQueryable(), Array.Empty<ItemCost>().AsPolarsQueryable(), AsOf, 26)
            .ToList().Single(w => w.ITEMNUM == "a" && w.Step == 5);
        Assert.Equal((0.0, 6.0, 6.0), (week5.Future, week5.Short, week5.Gap));
    }

    [Fact]
    public void Forecast_within_the_lead_time_met_late_or_not_at_all_is_one_exception_an_item_a_cause_a_supply()
    {
        Dictionary<(string, string), long?> leads = new() { [("a", "1")] = 21, [("b", "1")] = null };
        var (symptoms, causes) = ReturnToForecast.Exceptions(Pegs, new HashSet<string> { "b|1|Unsourced" }, leads, AsOf);

        Assert.Equal(
            ["a|1|ForecastNotReturned 07-21 4", "b|1|ForecastNotReturned 08-18 2"],
            symptoms.Select(s => FormattableString.Invariant($"{s.ExceptionId} {s.NeedDate:MM-dd} {s.ShortQty}")));
        Assert.Equal(
        [
            "a|1|ForecastNotReturned SUPPLY_LATE po_line PO1|10 - 1 of the forecast W01 available from 2025-07-28, up to 7 days after the required date",
            "a|1|ForecastNotReturned NO_SUPPLY   - 3 of the forecast W03 without planned supply",
            "b|1|ForecastNotReturned NO_SUPPLY   b|1|Unsourced 2 of the forecast W05 without planned supply",
        ], causes.Select(c => $"{c.ExceptionId} {c.CauseCode} {c.ObjectKind} {c.ObjectRef} {c.ParentExceptionId ?? "-"} {c.Detail}"));
    }

    [Fact]
    public void Firm_supply_only_pegs_again_without_the_planned_orders()
    {
        // Week 2 met by a planned order, week 3 by a PO line: without the planned order the PO line meets week 2, late.
        ForecastWeek[] weeks = [new("a", "1", "m", 2, 2), new("a", "1", "m", 3, 2)];
        NetForecast net = new(weeks.AsPolarsQueryable(), [], new HashSet<(string, string)>(), [], weeks.AsPolarsQueryable());
        EtaRow[] etas = [new("a", "1", "PO1", "10", "v1", "Vessel", 2, Week(3), "", null, null, null, 1, "Y", "N")];
        SmartOrder[] planned = [new("a", "1", "v2", "Courier", "Main", 2, 7, Week(2), null, "Y", null, null, "Steady Demand", "Active", 0, 0, 0, 0, 0, 1, null, null, AsOf)];
        IQueryable<DemandLine> lines = new DemandLine[] { new("a", "1", AsOf.AddDays(-30), 1) }.AsPolarsQueryable();
        IQueryable<Replacement> none = Array.Empty<Replacement>().AsPolarsQueryable();
        IQueryable<ItemCost> costs = Array.Empty<ItemCost>().AsPolarsQueryable();

        using Polars.CSharp.DataFrame pegs = Pegging.Of(
            net, Array.Empty<ItemSafety>().AsPolarsQueryable(), Array.Empty<OnHand>().AsPolarsQueryable(), etas.AsPolarsQueryable(), planned.AsPolarsQueryable(),
            lines, none, AsOf).ToDataFrame();
        List<RtfWeek> all = ReturnToForecast.Of(pegs.AsQueryable<Peg>(), net, Array.Empty<ItemLead>().AsPolarsQueryable(), costs, AsOf, 26).ToList();
        using Polars.CSharp.DataFrame firm = ReturnToForecast.Firm(
            net, Array.Empty<ItemSafety>().AsPolarsQueryable(), Array.Empty<OnHand>().AsPolarsQueryable(), etas.AsPolarsQueryable(), lines, none, costs, AsOf, 26,
            [new("a", "1", Pegging.Forecast, "W02", 2, Netting.NewFcst, 2), new("a", "1", Pegging.Forecast, "W03", 3, Netting.NewFcst, 2)], new Dictionary<(string, string), long?>());

        Assert.Equal(
            ["a 07-28 W2: F2 O0 N2 D2 | oh0 po0 pl2 fu0 | late0 short0 | rtf2 gap0 0", "a 08-04 W3: F2 O0 N2 D2 | oh0 po2 pl0 fu0 | late0 short0 | rtf2 gap0 0"],
            all.Select(Show));
        Assert.Equal(
            ["a 07-28 W2: F2 O0 N2 D2 | oh0 po0 pl0 fu0 | late2@08-04 short0 | rtf0 gap2 0", "a 08-04 W3: F2 O0 N2 D2 | oh0 po0 pl0 fu0 | late0 short2 | rtf0 gap2 0"],
            firm.AsQueryable<RtfWeek>().ToList().Select(Show));
    }
}
