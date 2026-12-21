using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.Network;

namespace QMS.Tests;

public sealed class PeggingTests
{
    private static readonly DateOnly AsOf = new(2025, 7, 18); // a Friday: forecast week 1 begins Monday 21 July

    private static EtaRow Eta(string po, double quantity, DateOnly eta, string item = "a") =>
        new(item, "1", po, "10", "v1", "Vessel", quantity, eta, "", null, null, null, 1, "Y", "N");

    private static SmartOrder Planned(double quantity, DateOnly arrival, string item = "a") =>
        new(item, "1", "v2", "Courier", "Main", (long)quantity, 7, arrival, null, "Y", null, null, "Steady Demand", "Active", 0, 0, 0, 0, 0, 1, null, null, AsOf);

    private static List<Peg> Peg(
        Consumption[] orders, ForecastWeek[] forecast, ItemSafety[] safeties, OnHand[] stock, EtaRow[] etas, SmartOrder[] planned, ItemLead[]? leads = null)
    {
        IQueryable<Peg> query = Pegging.Of(
            new NetForecast(forecast.AsPolarsQueryable(), orders, new HashSet<(string, string)>(), [], forecast.AsPolarsQueryable()), safeties.AsPolarsQueryable(), stock.AsPolarsQueryable(),
            etas.AsPolarsQueryable(), planned.AsPolarsQueryable(), new DemandLine[] { new("a", "1", AsOf.AddDays(-30), 1) }.AsPolarsQueryable(),
            Array.Empty<Replacement>().AsPolarsQueryable(), AsOf, leads?.AsPolarsQueryable());
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        // In the order of need, then of supply: the table's rows as written.
        return [.. query.ToList().OrderBy(p => p.NeedDate == null ? 1 : 0).ThenBy(p => p.DemandKind == Pegging.Safety ? 1 : 0).ThenBy(p => p.NeedDate)
            .ThenBy(p => p.AvailableDate == null ? 1 : 0).ThenBy(p => p.AvailableDate)];
    }

    private static string Show(Peg p) => FormattableString.Invariant(
        $"{(p.DemandKind == "" ? "-" : p.DemandKind)}{(p.DemandRef == "" ? "" : " " + p.DemandRef)} <- {(p.SupplyKind == "" ? "-" : p.SupplyKind)}{(p.SupplyRef == "" ? "" : " " + p.SupplyRef)} {p.Quantity}{(p.DaysLate > 0 ? $" late {p.DaysLate}" : "")}");

    [Fact]
    public void Demand_takes_supply_earliest_first_orders_before_forecast_on_a_day_and_safety_stock_last()
    {
        // On hand 10, of it 7 allocated: 4 to the known order wanted Wednesday 23 July, 3 to orders past due.
        List<Peg> pegs = Peg(
            [new("a", "1", "o", "1", new(2025, 7, 23), 1, 1, 4)],
            [new("a", "1", "Steady Demand", 1, 6), new("a", "1", "Steady Demand", 2, 0)],
            [new("a", "1", 0.85, 8, 8, AsOf)],
            [new("a", "1", 10, 3)],
            [Eta("PO1", 10, new(2025, 7, 28))],
            [Planned(20, new(2025, 8, 15))]);

        Assert.Equal(pegs.Count, pegs.Select(p => (p.DemandKind, p.DemandRef, p.SupplyKind, p.SupplyRef)).Distinct().Count()); // the table's key
        Assert.Equal(
        [
            "allocated <- on_hand 3", // needed at the as-of
            "forecast W01 <- on_hand 6", // week 1, from Monday 21 July
            "order o|1 <- on_hand 1", "order o|1 <- po_line PO1|10 3 late 5",
            "safety <- po_line PO1|10 7 late 10", "safety <- planned v2|Courier 1 late 28",
            "- <- planned v2|Courier 19", // excess
        ], pegs.Select(Show));

        var (symptoms, causes) = Pegging.Exceptions(pegs, new HashSet<string>());
        PlanException late = Assert.Single(symptoms);
        Assert.Equal(("a|1|OrderLate|o|1", 3.0, new DateOnly(2025, 7, 23)), (late.ExceptionId, late.ShortQty, late.NeedDate));
        ExceptionCause cause = Assert.Single(causes);
        Assert.Equal((PlanExceptions.SupplyLate, PlanExceptions.PoLine, "PO1|10", "v1"), (cause.CauseCode, cause.ObjectKind, cause.ObjectRef, cause.CauseLocation));
    }

    [Fact]
    public void The_safety_stock_comes_before_the_forecast_beyond_the_lead_time_which_a_later_order_buys()
    {
        // 10 on hand; forecast 4 in week 1 (from Monday 21 July, 3 days on) and 5 in week 2 (10 days on); safety stock 3.
        ForecastWeek[] forecast = [new("a", "1", "Steady Demand", 1, 4), new("a", "1", "Steady Demand", 2, 5)];
        ItemSafety[] safety = [new("a", "1", 0.85, 3, 3, AsOf)];
        OnHand[] stock = [new("a", "1", 10, 10)];

        // A lead time of a week: week 2 is beyond it, and has what the safety stock leaves.
        Assert.Equal(
            ["forecast W01 <- on_hand 4", "safety <- on_hand 3", "forecast W02 <- - 2", "forecast W02 <- on_hand 3"],
            Peg([], forecast, safety, stock, [], [], [new("a", "1", 7)]).Select(Show).Order(StringComparer.Ordinal).OrderBy(Rank));
        // Without a lead time all the forecast is within it: the safety stock comes last.
        Assert.Equal(
            ["forecast W01 <- on_hand 4", "safety <- - 2", "safety <- on_hand 1", "forecast W02 <- on_hand 5"],
            Peg([], forecast, safety, stock, [], [], [new("a", "1", null)]).Select(Show).Order(StringComparer.Ordinal).OrderBy(Rank));

        static int Rank(string shown) => shown.StartsWith("forecast W01", StringComparison.Ordinal) ? 0 : shown.StartsWith("safety", StringComparison.Ordinal) ? 1 : 2;
    }

    [Fact]
    public void Safety_stock_not_there_by_the_end_of_the_lead_time_is_an_exception_with_its_root_causes()
    {
        static Peg Safety(string item, string kind, string reference, DateOnly? available, double quantity, string vendor = "") =>
            new(item, "1", Pegging.Safety, "", AsOf, kind, reference, vendor, available, quantity, available == null ? null : available.Value.DayNumber - AsOf.DayNumber);
        DateOnly end = AsOf.AddDays(30); // a lead time of 30 days
        Peg[] pegs =
        [
            // a: 2 on hand, 3 by a PO line after the lead time, 1 by a planned order after it, 1 without supply; its orders exceed the forecast, and a flight waits.
            Safety("a", Pegging.OnHandSupply, "", AsOf, 2), Safety("a", Pegging.PoLine, "P1|2", end.AddDays(40), 3, "v1"),
            Safety("a", Pegging.Planned, "v1|Vessel", end.AddDays(5), 1, "v1"), Safety("a", "", "", null, 1),
            // b: all there in time, a PO line on the last day of the lead time. c: no lead time, nothing to measure by.
            Safety("b", Pegging.PoLine, "P2|1", end, 4, "v1"), Safety("c", "", "", null, 5),
        ];
        Dictionary<(string, string), long?> leads = new() { [("a", "1")] = 30, [("b", "1")] = 30, [("c", "1")] = null };
        HashSet<string> known = ["a|1|OverConsumed", "a|1|Late"];

        var (symptoms, causes) = Pegging.SafetyExceptions(pegs, known, leads, AsOf, [new("a", "1", "v2", "Air", 6, AsOf.AddDays(9))]);

        PlanException shortfall = Assert.Single(symptoms);
        Assert.Equal(("a|1|SafetyShort", end, 5.0, PlanExceptions.SafetyShort), (shortfall.ExceptionId, shortfall.NeedDate, shortfall.ShortQty, shortfall.Symptom));
        Assert.Equal(
        [
            "LATE_BY_LEADTIME planned_order v1|Vessel a|1|Late 1 by the planned order, available on 2025-08-22", // by the day it comes
            "SAFETY_PO_AFTER_LEAD po_line P1|2 - 3 available on 2025-09-26, 40 days after the lead time ends",
            "NO_SUPPLY   - 1 of the safety stock without planned supply",
            "ORDER_ABOVE_FORECAST exception a|1|OverConsumed a|1|OverConsumed Open orders exceed the forecast",
            "FLIGHT_NOT_APPROVED route v2|Air - 6 by air would be available on 2025-07-27",
        ], causes.Select(c => $"{c.CauseCode} {c.ObjectKind} {c.ObjectRef} {c.ParentExceptionId ?? "-"} {c.Detail}"));
        Assert.Equal(causes.Count, causes.Select(c => (c.ExceptionId, c.CauseCode, c.ObjectKind, c.ObjectRef)).Distinct().Count()); // the causes' key
    }

    [Fact]
    public void Each_excess_has_its_reason_no_demand_lot_size_a_new_items_po_line_or_supply_beyond_the_horizons_demand()
    {
        static Peg Excess(string item, string kind, string reference = "") => new(item, "1", "", "", null, kind, reference, "", AsOf, 5, null);
        static Peg Met(string item) => new(item, "1", Pegging.Forecast, "W01", AsOf.AddDays(3), Pegging.OnHandSupply, "", "", AsOf, 1, 0);
        Peg[] pegs =
        [
            Excess("idle", Pegging.OnHandSupply), Excess("idle", Pegging.PoLine, "P1|1"), // no demand at all, whatever the supply
            Met("lot"), Excess("lot", Pegging.Planned, "v|Courier"),
            Met("young"), Excess("young", Pegging.PoLine, "P2|1"),
            Met("held"), Excess("held", Pegging.PoLine, "P3|1"), Excess("held", Pegging.OnHandSupply),
            new("short", "1", Pegging.Order, "o|1", AsOf, "", "", "", null, 2, null), // short: no supply, nothing to explain
        ];
        DemandClass Kind(string item, string type) => new(item, "1", type, 1, 0, null, null, null, "Active", AsOf);
        IQueryable<Peg> query = Pegging.WithExcessReasons(pegs.AsPolarsQueryable(), new[] { Kind("young", "New Item"), Kind("held", "Steady Demand") }.AsPolarsQueryable());
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());

        Assert.Equal(
        [
            ("held", Pegging.OnHandSupply, Pegging.StockBeyondDemand), ("held", Pegging.PoLine, Pegging.PoBeyondDemand),
            ("idle", Pegging.OnHandSupply, Pegging.NoDemand), ("idle", Pegging.PoLine, Pegging.NoDemand),
            ("lot", Pegging.Planned, Pegging.LotSize), ("young", Pegging.PoLine, Pegging.NewItem),
        ], query.ToList().Where(p => p.DemandKind == "").Select(p => (p.ITEMNUM, p.SupplyKind, p.DemandRef)).OrderBy(p => p));
        Assert.Equal(pegs.Where(p => p.DemandKind != "").OrderBy(p => p.ITEMNUM), query.ToList().Where(p => p.DemandKind != "").OrderBy(p => p.ITEMNUM));
    }

    [Fact]
    public void An_order_without_supply_is_short_and_its_cause_chains_to_the_items_unsourced_exception()
    {
        List<Peg> pegs = Peg([new("a", "1", "o", "2", new(2025, 7, 30), 2, null, 5)], [], [], [new("a", "1", 2, 2)], [], []);

        Assert.Equal(["order o|2 <- on_hand 2", "order o|2 <- - 3"], pegs.Select(Show));
        var (symptoms, causes) = Pegging.Exceptions(pegs, new HashSet<string> { "a|1|Unsourced" });
        Assert.Equal(3.0, Assert.Single(symptoms).ShortQty);
        ExceptionCause cause = Assert.Single(causes);
        Assert.Equal((PlanExceptions.NoSupply, "a|1|Unsourced"), (cause.CauseCode, cause.ParentExceptionId));

        // Wanted 12 days after the as-of: within a lead time of 14 days it is short, beyond one of 7 a later order buys it.
        Dictionary<(string, string), long?> leads14 = new() { [("a", "1")] = 14 }, leads7 = new() { [("a", "1")] = 7 };
        Assert.Single(Pegging.Exceptions(pegs, new HashSet<string>(), leads14, AsOf).Symptoms);
        Assert.Empty(Pegging.Exceptions(pegs, new HashSet<string>(), leads7, AsOf).Symptoms);
    }

    [Fact]
    public void A_planned_order_late_chains_to_the_items_late_exception_and_an_overdue_eta_counts_from_the_as_of()
    {
        List<Peg> pegs = Peg(
            [new("a", "1", "o", "3", new(2025, 7, 21), 1, 1, 6)], [], [], [],
            [Eta("PO2", 2, new(2025, 7, 1))], [Planned(4, new(2025, 7, 25))]);

        Assert.Equal(["order o|3 <- po_line PO2|10 2", "order o|3 <- planned v2|Courier 4 late 4"], pegs.Select(Show));
        Assert.Equal(AsOf, pegs[0].AvailableDate);
        var (_, causes) = Pegging.Exceptions(pegs, new HashSet<string> { "a|1|Late" });
        ExceptionCause cause = Assert.Single(causes);
        Assert.Equal((PlanExceptions.PlannedOrder, "v2|Courier", "a|1|Late"), (cause.ObjectKind, cause.ObjectRef, cause.ParentExceptionId));
    }

    [Fact]
    public void A_branchs_demand_met_by_a_transfer_order_is_chained_to_what_meets_that_order_at_the_source()
    {
        DateOnly now = new(2025, 7, 18), later = new(2025, 8, 1);
        // Transfer order T|1 of 5 from warehouse 1 to 3: at 3 it meets the allocated 2 and the forecast of week 3; at 1 it takes 1 on hand and 4 of a PO line coming later.
        Peg[] pegs =
        [
            new("x", "3", Pegging.Allocated, "", now, Pegging.PoLine, "T|1", "W1", now, 2, 0),
            new("x", "3", Pegging.Forecast, "W03", new(2025, 8, 4), Pegging.PoLine, "T|1", "W1", now, 3, 0),
            new("x", "1", Pegging.Transfer, "3|T|1", now, Pegging.OnHandSupply, "", "", now, 1, 0),
            new("x", "1", Pegging.Transfer, "3|T|1", now, Pegging.PoLine, "P|9", "v", later, 4, 14),
        ];
        OpenTransfer order = new("T", "1", "x", "1", "3", 5, 5, 5, now, QMS.Core.Network.Transfers.SendNow, 0, now, "Truck", 1, "2 t", 5, 35_000, now);
        List<PegLink> chain = PegChain.Of(pegs, [order], [], [new("1", "3", "W1", "Truck")]);
        Assert.Equal(
            [(Pegging.Allocated, "", Pegging.OnHandSupply, "", 1.0), (Pegging.Allocated, "", Pegging.PoLine, "P|9", 1.0), (Pegging.Forecast, "W03", Pegging.PoLine, "P|9", 3.0)],
            chain.Select(l => (l.DemandKind, l.DemandRef, l.SupplyKind, l.SupplyRef, l.Quantity)));
        Assert.All(chain, l => Assert.Equal(("3", "3|T|1", "1"), (l.Warehouse, l.Transfer, l.FromWarehouse)));

        // Three days to the branch: the stock is there on the 21st; the PO line at the source on 1 August, so there on the 4th.
        // An order wanted on the 1st looked in time at the branch, where the transfer order is due now: it is late, by the PO line.
        Peg[] ordered = [pegs[0], pegs[1] with { DemandKind = Pegging.Order, DemandRef = "S|1", NeedDate = later }, pegs[2], pegs[3]];
        List<PegLink> dated = PegChain.Of(ordered, [order], [], [new("1", "3", "W1", "Truck")], new Dictionary<(string, string), long?> { [("x", "3")] = 3 }, now);
        Assert.Equal([(new DateOnly(2025, 7, 21), 3L), (new DateOnly(2025, 8, 4), 17L), (new DateOnly(2025, 8, 4), 3L)], dated.Select(l => (l.Arrives!.Value, l.DaysLate!.Value)));
        var (symptoms, causes) = PegChain.Exceptions(dated, new HashSet<string>());
        PlanException late = Assert.Single(symptoms);
        Assert.Equal(("x|3|OrderLate|S|1", "3", 3.0), (late.ExceptionId, late.Warehouse, late.ShortQty));
        ExceptionCause cause = Assert.Single(causes);
        Assert.Equal((PlanExceptions.SupplyLate, "v", PlanExceptions.PoLine, "P|9"), (cause.CauseCode, cause.CauseLocation, cause.ObjectKind, cause.ObjectRef));
        Assert.Equal("3 available at warehouse 1 on 2025-08-01, so here on 2025-08-04, 3 days after the required date", cause.Detail);
        Assert.Empty(PegChain.Exceptions(dated, new HashSet<string> { late.ExceptionId }).Symptoms); // found at the branch already: not again

        // An order late by two links through the same PO line: one cause, of both, the later of them.
        List<PegLink> twice = [dated[2] with { Quantity = 1, DaysLate = 2 }, dated[2] with { Quantity = 2, DemandRef = "S|1" }];
        ExceptionCause both = Assert.Single(PegChain.Exceptions(twice, new HashSet<string>()).Causes);
        Assert.StartsWith("3 available at warehouse 1", both.Detail);

        // A transfer to leave now: one planned order at 3 for the weeks due 0 and 1, and their demand at 1 in that order; 1 of it short there.
        PlannedTransfer Due(long week, long quantity) => new("y", "1", "3", week, 0, now, quantity, 1, 1, 1, 2, 2, 1_500, now, "Parcel");
        Peg[] planned =
        [
            new("y", "3", Pegging.Forecast, "W01", new(2025, 7, 21), Pegging.Planned, "W1|Truck", "W1", new(2025, 7, 25), 3, 4),
            new("y", "1", Pegging.Transfer, "3|W00", now, Pegging.OnHandSupply, "", "", now, 2, 0),
            new("y", "1", Pegging.Transfer, "3|W01", new(2025, 7, 21), Pegging.OnHandSupply, "", "", now, 0.5, 0),
            new("y", "1", Pegging.Transfer, "3|W01", new(2025, 7, 21), "", "", "", null, 0.5, null),
        ];
        Assert.Equal(
            [("3|W00", Pegging.OnHandSupply, 2.0), ("3|W01", "", 0.5), ("3|W01", Pegging.OnHandSupply, 0.5)], // what is short there, first
            PegChain.Of(planned, [], [Due(0, 2), Due(1, 1)], [new("1", "3", "W1", "Truck")]).Select(l => (l.Transfer, l.SupplyKind, l.Quantity)));
    }
}
