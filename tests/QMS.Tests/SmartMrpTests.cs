using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.Fcl;
using QMS.Core.LeadTime;
using QMS.Core.Route;

namespace QMS.Tests;

public sealed class SmartMrpTests
{
    private static readonly DateOnly AsOf = new(2025, 7, 18); // a Friday of the week from 14 July

    private static TransportStats Stats(string mode, double days, double perKg) => new("main", mode, "1", days, 1, days, days, days, days, 5, perKg, 100, AsOf);

    /// <summary>
    /// One Steady item, 5 a week forecast; from its main vendor by sea (10 days to prepare, 40 on the way: 8 weeks) or by
    /// courier (13 days), 2 kg a piece.
    /// </summary>
    private static MrpData Data(
        double available, double safety, bool bySea = true, EtaRow[]? etas = null, double onOrder = 0, ItemGoods? goods = null, CargoRules? cargo = null,
        VendorMode[]? off = null, TransportOverride[]? overrides = null)
    {
        TransportStats[] transport = [Stats("Courier", 3, 500), .. bySea ? [Stats("Vessel", 40, 10)] : Array.Empty<TransportStats>()];
        return new(
            Array.Empty<DemandLine>().AsPolarsQueryable(), Array.Empty<Replacement>().AsPolarsQueryable(),
            new[] { new DemandClass("a", "1", "Steady Demand", 20, 0, 0.3, null, null, "Active", AsOf) }.AsPolarsQueryable(),
            Enumerable.Range(1, 12).Select(step => new ForecastWeek("a", "1", "Steady Demand", step, 5)).AsPolarsQueryable(),
            new[] { new ItemSafety("a", "1", 0.9, safety, safety, AsOf) }.AsPolarsQueryable(),
            new[] { new ItemDescription("a", "desc", "main", "vendor", "LIGHT") }.AsPolarsQueryable(),
            new[] { new WarehouseOrdering("a", "1", 20, 0, 1, 1) }.AsPolarsQueryable(),
            new[] { new Stock("a", "1", available, onOrder) }.AsPolarsQueryable(),
            (etas ?? []).AsPolarsQueryable(),
            new RouteMasters(
                Array.Empty<TransportPreference>().AsPolarsQueryable(), new[] { new ItemWeight("a", "main", 2) }.AsPolarsQueryable(), transport.AsPolarsQueryable(),
                Array.Empty<VendorLeadTime>().AsPolarsQueryable(),
                new[] { new PrepareStats("a", "main", "1", 10, 1, 10, 10, 12, 10, 4, AsOf) }.AsPolarsQueryable(),
                new[] { new WarehouseItem("a", "1", 20, 0) }.AsPolarsQueryable(),
                off?.AsPolarsQueryable(), overrides?.AsPolarsQueryable()),
            goods == null ? null : new[] { goods }.AsPolarsQueryable(), cargo ?? LotSizingTests.Rules);
    }

    private static string Show(SmartOrder o) => FormattableString.Invariant($"{o.Plan} {o.TransportMode} {o.OrderQty} {o.ArrivalDate:yyyy-MM-dd} {o.InTime} {o.Freight}");

    /// <summary>
    /// One Steady item, 5 a week forecast; from its main vendor by sea (10 days to prepare, 40 on the way: 8 weeks) or by
    /// courier (13 days), 2 kg a piece.
    /// </summary>
    private static string[] Plan(
        double available, double safety, bool bySea = true, EtaRow[]? etas = null, double onOrder = 0, ItemGoods? goods = null, MrpParams? settings = null,
        CargoRules? cargo = null, int horizonWeeks = ForecastParams.DefaultHorizonWeeks, VendorMode[]? off = null, TransportOverride[]? overrides = null)
    {
        MrpData data = Data(available, safety, bySea, etas, onOrder, goods, cargo, off, overrides);
        IQueryable<SmartOrder> query = SmartMrp.Of(data, AsOf, settings, horizonWeeks);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        return [.. query.ToList().Select(Show)];
    }

    /// <summary>The plan's exceptions, a symptom a line and its causes after it.</summary>
    private static string[] Exceptions(double available, double safety, bool bySea = true, VendorMode[]? off = null, ItemGoods? goods = null)
    {
        MrpData data = Data(available, safety, bySea, goods: goods, off: off);
        // As MrpTable does: the plan made once, then its exceptions; a query in its place would be planned again in every branch.
        using DataFrame planned = SmartMrp.Of(data, AsOf).ToDataFrame();
        var (symptoms, causes) = PlanExceptions.Of(planned.AsQueryable<SmartOrder>(), data, AsOf);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", causes.Explain()); // no row-by-row callback, the master cell's name included
        List<ExceptionCause> why = causes.ToList();
        return [.. symptoms.ToList().OrderBy(e => e.ExceptionId).SelectMany(e => new[] { FormattableString.Invariant($"{e.ExceptionId} {e.NeedDate:yyyy-MM-dd} {e.ShortQty}") }
            .Concat(why.Where(c => c.ExceptionId == e.ExceptionId).OrderBy(c => c.ObjectRef).Select(c => $"  {c.CauseCode} {c.CauseLocation} {c.ObjectKind} {c.ObjectRef}")))];
    }

    [Fact]
    public void An_item_whose_routes_are_all_switched_off_is_not_ordered_but_said_to_be_unbuyable()
    {
        // Without a sea route, by courier 5; the courier switched off: no route, its main vendor none either.
        Assert.Equal(["Main Courier 5 2025-07-31 Y 5100"], Plan(25, 20, bySea: false));
        VendorMode[] courierOff = [new("main", "Courier")];
        // Not ordered; what it would need over the planning horizon, 26 weeks of 5 and 20 of safety stock less 25.
        Assert.Equal(["Unsourced Default 125 2025-07-18 Y "], Plan(25, 20, bySea: false, off: courierOff));
        Assert.Equal(["a|1|Unsourced 2025-07-28 125", "  NO_ACTIVE_SOURCE main master_cell VENDOR_MASTER[main, Courier].IS_ACTIVE"],
            Exceptions(25, 20, bySea: false, off: courierOff));
    }

    [Fact]
    public void Goods_that_never_fly_have_no_route_by_air_and_without_the_sea_cannot_be_bought()
    {
        ItemGoods bar = new("a", "HEAVY", "A13", "LONG BAR", 2, 1000);
        Assert.Equal(["Main Courier 5 2025-07-31 Y 5100"], Plan(25, 20, bySea: false, goods: new("a", "HEAVY", "C21", "BLOCK", 2, 1000)));
        Assert.Equal(["Unsourced Default 125 2025-07-18 Y "], Plan(25, 20, bySea: false, goods: bar));
        Assert.Equal(["a|1|Unsourced 2025-07-28 125", "  ROUTE_NOT_ALLOWED main constraint air freight not permitted: main|Courier"],
            Exceptions(25, 20, bySea: false, goods: bar));
    }

    [Fact]
    public void An_item_with_no_route_at_all_is_not_ordered_from_its_main_vendor_but_said_to_have_none()
    {
        MrpData data = Data(25, 20, bySea: false);
        data = data with { Routes = data.Routes with { Transport = Array.Empty<TransportStats>().AsPolarsQueryable() } };
        Assert.Equal(["Unsourced Default 125 2025-07-18 Y "], SmartMrp.Of(data, AsOf).ToList().Select(Show));
        // As MrpTable does: the plan made once, then its exceptions; a query in its place would be planned again in every branch.
        using DataFrame planned = SmartMrp.Of(data, AsOf).ToDataFrame();
        var (symptoms, causes) = PlanExceptions.Of(planned.AsQueryable<SmartOrder>(), data, AsOf);
        Assert.Equal("a|1|Unsourced", Assert.Single(symptoms.ToList()).ExceptionId);
        Assert.Equal(PlanExceptions.NoRoute, Assert.Single(causes.ToList()).CauseCode);
    }

    [Fact]
    public void A_route_switched_off_is_never_taken_and_what_comes_late_says_why()
    {
        // The courier off, nothing flies: all 30 by sea, after the week needed.
        Assert.Equal(["Sea Vessel 30 2025-09-06 N 700"], Plan(30, 20, off: [new("main", "Courier")]));
        Assert.Equal(["a|1|Late 2025-08-04 30", "  LATE_BY_LEADTIME main route main|Vessel"], Exceptions(30, 20, off: [new("main", "Courier")]));
        // Switched on, the bridge flies 20 in time; the sea's 10 still come late.
        Assert.Equal(["a|1|Late 2025-08-04 10", "  LATE_BY_LEADTIME main route main|Vessel"], Exceptions(30, 20));
    }

    [Fact]
    public void An_override_comes_before_the_measured_transport_and_moves_the_lead_time()
    {
        // The sea's 40 days measured: 20 short before it comes, 10 fly. Overridden by 20 (10 to prepare, 20 on the way, 5
        // weeks in place of 8): the sea comes in time, 5 weeks of 5 less 20, nothing flies.
        Assert.Equal(["Bridge Courier 10 2025-07-31 Y 10100", "Sea Vessel 10 2025-09-06 N 300"], Plan(20, 0));
        Assert.Equal(["Sea Vessel 5 2025-08-17 Y 200"], Plan(20, 0, overrides: [new("main", "Vessel", 20, "test")]));
    }

    [Fact]
    public void Planned_by_the_sea_an_order_goes_by_sea_when_it_comes_in_time()
    {
        // 8 weeks of 5 and no safety stock less 30: 10. Below 0 in the 7th week from now; the sea comes within it.
        Assert.Equal(["Sea Vessel 10 2025-09-06 Y 300"], Plan(30, 0));
    }

    [Fact]
    public void The_stock_is_projected_over_the_planning_horizon_only()
    {
        // As in the bridge's own test: by the 6th week, before the sea, 20 short; 20 fly.
        Assert.Equal(["Bridge Courier 20 2025-07-31 Y 20100", "Sea Vessel 10 2025-09-06 N 300"], Plan(30, 20, horizonWeeks: 6));
        // Seen 4 weeks ahead only, the stock is 10 at the most short: 10 fly, the rest of the order goes by sea.
        Assert.Equal(["Bridge Courier 10 2025-07-31 Y 10100", "Sea Vessel 20 2025-09-06 N 500"], Plan(30, 20, horizonWeeks: 4));
    }

    [Fact]
    public void What_falls_short_before_the_sea_flies_as_part_of_the_order()
    {
        // 40 and 20 of safety stock less 30: 30. Below 20 in the 3rd week; the courier comes in the 2nd, the sea in the
        // 7th: by the 6th the stock would be 0, 20 short. 20 fly, 10 go by sea.
        Assert.Equal(["Bridge Courier 20 2025-07-31 Y 20100", "Sea Vessel 10 2025-09-06 N 300"], Plan(30, 20));
    }

    [Fact]
    public void Bridged_to_zero_only_what_would_run_out_flies()
    {
        // As above, by the 6th week the stock would be 0: 20 short of the safety stock, none of zero. All goes by sea.
        Assert.Equal(["Sea Vessel 30 2025-09-06 N 700"], Plan(30, 20, settings: new() { BridgeTo = 0 }));
        // With 10 available it would be -20: 20 fly to keep it from running out (40 to the safety stock), 30 by sea.
        Assert.Equal(["Bridge Courier 20 2025-07-31 N 20100", "Sea Vessel 30 2025-09-06 N 700"], Plan(10, 20, settings: new() { BridgeTo = 0 }));
        // Half the safety stock: 10 above zero, so 30 fly and 20 go by sea.
        Assert.Equal(["Bridge Courier 30 2025-07-31 N 30100", "Sea Vessel 20 2025-09-06 N 500"], Plan(10, 20, settings: new() { BridgeTo = 0.5 }));
    }

    [Fact]
    public void Goods_barred_from_flying_never_fly_other_consolidated_goods_may()
    {
        // As above, 20 would fly; a long bar goes all by sea, late. A block (consolidated, but no bar) still flies the shortfall.
        Assert.Equal(["Sea Vessel 30 2025-09-06 N 700"], Plan(30, 20, goods: new("a", "HEAVY", "A13", "LONG BAR", 2, 1000)));
        Assert.Equal(
            ["Bridge Courier 20 2025-07-31 Y 20100", "Sea Vessel 10 2025-09-06 N 300"], Plan(30, 20, goods: new("a", "HEAVY", "C21", "BLOCK", 2, 1000)));
    }

    [Fact]
    public void A_bridge_heavier_than_may_fly_goes_by_sea_with_the_rest()
    {
        // The block's 20 to fly weigh 20 x 2 x 1.15 = 46 kg gross: under 50 kg they fly, over 40 kg the whole order goes by sea.
        ItemGoods block = new("a", "HEAVY", "C21", "BLOCK", 2, 1000);
        Assert.Equal(
            ["Bridge Courier 20 2025-07-31 Y 20100", "Sea Vessel 10 2025-09-06 N 300"], Plan(30, 20, goods: block, cargo: LotSizingTests.Rules with { MaxAirKg = 50 }));
        Assert.Equal(["Sea Vessel 30 2025-09-06 N 700"], Plan(30, 20, goods: block, cargo: LotSizingTests.Rules with { MaxAirKg = 40 }));
    }

    [Fact]
    public void The_piece_an_order_is_rounded_up_by_flies_with_the_bridge_not_by_sea_alone()
    {
        // 20.9 of safety stock, 30 available, 9.8 coming in the 7th week (after the bridge's weeks): by the 6th week the
        // stock would be 20.9 short, 21 fly; the order is 40 + 20.9 - 30 - 9.8 = 21.1, 22 whole pieces. The 22nd is only
        // the rounding up: it flies too, rather than alone by sea.
        EtaRow late = new("a", "1", "p", "1", "main", "Vessel", 9.8, new(2025, 9, 2), Etas.Shipped, "N", null, null, 0, null, "False");
        Assert.Equal(["Bridge Courier 22 2025-07-31 Y 22100"], Plan(30, 20.9, etas: [late], onOrder: 9.8));
        // A whole piece wanted later still goes by sea: 21.1 + 1 wanted, 23, of which 21 fly and 2 by sea.
        Assert.Equal(["Bridge Courier 21 2025-07-31 Y 21100", "Sea Vessel 2 2025-09-06 N 140"], Plan(30, 20.9, etas: [late with { InTransitQty = 8.8 }], onOrder: 8.8));
    }

    [Fact]
    public void Without_a_sea_route_the_other_takes_all()
    {
        // Planned by the courier's 13 days, 2 weeks: 10 and 20 less 30, nothing; with 25, 5.
        Assert.Empty(Plan(30, 20, bySea: false));
        Assert.Equal(["Main Courier 5 2025-07-31 Y 5100"], Plan(25, 20, bySea: false));
    }

    [Fact]
    public void An_eta_counts_in_the_week_it_comes()
    {
        // 10 available, 20 of safety stock: short already. Without anything coming: 40 and 20 less 10, 50; by the 6th week
        // the stock would be -20, 40 short: 40 fly, 10 by sea.
        Assert.Equal(["Bridge Courier 40 2025-07-31 N 40100", "Sea Vessel 10 2025-09-06 N 300"], Plan(10, 20));
        // 20 on order, coming in the 2nd week: 30 to order, by the 6th week the stock would be 0, 20 short: 20 fly.
        EtaRow eta = new("a", "1", "p", "1", "main", "Vessel", 20, new(2025, 7, 30), Etas.Shipped, "N", null, null, 0, null, "False");
        Assert.Equal(["Bridge Courier 20 2025-07-31 N 20100", "Sea Vessel 10 2025-09-06 N 300"], Plan(10, 20, etas: [eta], onOrder: 20));
    }

    [Fact]
    public void What_the_rule_stops_from_flying_is_kept_with_what_it_would_save_by_sea()
    {
        // Short before the sea comes: a bar waits for the ship, though a courier could bring some.
        MrpData data = Data(5, 10, goods: new("a", "HEAVY", "A13", "LONG BAR", 2, 1_000));
        using DataFrame ruled = SmartMrp.Of(data, AsOf).ToDataFrame();
        Assert.Equal(["Vessel"], ruled.AsQueryable<SmartOrder>().ToList().Select(o => o.TransportMode));
        using DataFrame free = SmartMrp.Of(data with { Cargo = data.Cargo! with { NeverFlyWord = null } }, AsOf).ToDataFrame();
        List<SmartOrder> asFree = free.AsQueryable<SmartOrder>().ToList();
        SmartOrder flown = asFree.Single(o => o.TransportMode == "Courier");

        using DataFrame stopped = Flights.Of(data, ruled.AsQueryable<SmartOrder>(), AsOf, null, ForecastParams.DefaultHorizonWeeks);
        BlockedFlight flight = Assert.Single(stopped.AsQueryable<BlockedFlight>().ToList());
        Assert.Equal((flown.OrderQty, flown.ArrivalDate, flown.Freight), (flight.OrderQty, flight.ArrivalDate, flight.Freight));
        Assert.Equal(ruled.AsQueryable<SmartOrder>().ToList().Sum(o => o.OrderQty) - asFree.Where(o => o.TransportMode == "Vessel").Sum(o => o.OrderQty), flight.SeaQtyLess);
        Assert.True(flight.SeaQtyLess > 0);
        Assert.Equal((long)Math.Ceiling(flight.OrderQty * 1_000 + flight.Freight!.Value), flight.Amount(flight.OrderQty));
        Assert.Equal((long)Math.Ceiling(1_000 + flight.Freight!.Value), flight.Amount(1)); // the freight of fewer is not known to be less

        string plan = Flights.Stopped(free.AsQueryable<SmartOrder>(), ruled.AsQueryable<SmartOrder>(), Cargo.Of(data.Goods!, data.Cargo!)).Explain();
        Assert.True(plan.StartsWith("[Query Plan - 100% Native Pushdown]"), plan);
        using DataFrame none = Flights.Of(data with { Goods = null }, ruled.AsQueryable<SmartOrder>(), AsOf, null, 26);
        Assert.True(none.IsEmpty);
    }
}
