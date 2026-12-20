using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.LeadTime;
using QMS.Core.Route;

namespace QMS.Tests;

public sealed class FclSimulationTests
{
    // One lane: LCL 12,000 a shipment and 40,000 a ton; a container at 7.5 t's LCL charge.
    private static readonly Dictionary<string, Lane> Lanes = new() { ["v"] = new(12_000, 40_000, 12_000 + 40_000 * 7.5) };

    private static FclOutcome Play(FclPolicy policy, double valuePerKg, double domestic = 0, double safetyScale = 1)
    {
        // Two items on the lane, 35 days by sea (5 weeks): 100 kg pieces, 6 and 4 pieces a week, 3 t a week together.
        FclItem[] items = [new("a", "1", "v", 35, 100, 50, 100 * valuePerKg, 1, "v"), new("b", "2", "v", 35, 100, 50, 100 * valuePerKg, 1, "v")];
        const int weeks = 40;
        IReadOnlyDictionary<(string, string), WeekPlan>[] plans =
        [
            .. Enumerable.Range(0, weeks).Select(_ => new Dictionary<(string, string), WeekPlan>
            {
                [("a", "1")] = new([.. Enumerable.Repeat(6.0, 12)], 12),
                [("b", "2")] = new([.. Enumerable.Repeat(4.0, 12)], 8),
            }),
        ];
        Dictionary<(string, string), double[]> demand = new()
        {
            [("a", "1")] = [.. Enumerable.Repeat(6.0, weeks)],
            [("b", "2")] = [.. Enumerable.Repeat(4.0, weeks)],
        };
        Dictionary<string, Lane> lanes = Lanes.ToDictionary(l => l.Key, l => l.Value with { Domestic = domestic });
        return FclSimulation.Simulate(items, plans, demand, lanes, new(), policy, warmup: 5, safetyScale: safetyScale);
    }

    [Fact]
    public void Pooling_saves_the_base_charges_and_consolidation_fills_containers_when_holding_is_cheap()
    {
        FclOutcome today = Play(FclPolicy.Today, 2), pooled = Play(FclPolicy.Pooled, 2), consolidated = Play(FclPolicy.Consolidated, 2);

        Assert.All([today, pooled, consolidated], o => Assert.Equal((1.0, 1.0), (o.FillRate, o.ForecastFill)));
        Assert.Equal(today.Lines, pooled.Lines);
        // Today: two shipments a week where two lines leave, each with its LCL base.
        Assert.Equal(2 * pooled.Shipments, today.Shipments);
        Assert.Equal(pooled.Shipments * 12_000.0, today.Freight - pooled.Freight, 6);
        Assert.Equal(0, pooled.Containers);
        Assert.True(consolidated.Containers > 0, $"{consolidated}");
        Assert.True(consolidated.Cost < pooled.Cost, $"{pooled}\n{consolidated}");
    }

    [Fact]
    public void Customs_and_delivery_are_charged_a_shipment_apart_from_the_freight()
    {
        FclOutcome bare = Play(FclPolicy.Today, 2), charged = Play(FclPolicy.Today, 2, domestic: 35_000);

        Assert.Equal(bare.Freight, charged.Freight, 6);
        Assert.Equal(charged.Shipments * 35_000.0, charged.Domestic);
        Assert.Equal(bare.Cost + charged.Domestic, charged.Cost, 6);
    }

    [Fact]
    public void More_safety_stock_holds_more()
    {
        FclOutcome plain = Play(FclPolicy.Pooled, 2), doubled = Play(FclPolicy.Pooled, 2, safetyScale: 2);

        Assert.Equal(2.0, doubled.SafetyScale);
        Assert.True(doubled.HoldingCost > plain.HoldingCost, $"{plain}\n{doubled}");
    }

    [Fact]
    public void Weeks_measured_in_two_windows_add_up_to_all()
    {
        FclItem[] items = [new("a", "1", "v", 35, 100, 50, 200, 1, "v")];
        IReadOnlyDictionary<(string, string), WeekPlan>[] plans =
            [.. Enumerable.Range(0, 30).Select(_ => new Dictionary<(string, string), WeekPlan> { [("a", "1")] = new([.. Enumerable.Repeat(6.0, 12)], 12) })];
        Dictionary<(string, string), double[]> demand = new() { [("a", "1")] = [.. Enumerable.Range(0, 30).Select(k => k % 3 == 0 ? 15.0 : 2.0)] };
        FclOutcome Play(int? from, int? to) => FclSimulation.Simulate(items, plans, demand, Lanes, new(), FclPolicy.Pooled, warmup: 5, measureFrom: from, measureTo: to);

        FclOutcome all = Play(null, null), early = Play(null, 17), late = Play(17, null);

        Assert.Equal((25L, 12L, 13L), (all.Weeks, early.Weeks, late.Weeks));
        Assert.Equal(all.Demand, early.Demand + late.Demand, 9);
        Assert.Equal(all.Served, early.Served + late.Served, 9);
        Assert.Equal(all.Freight, early.Freight + late.Freight, 6);
    }

    [Fact]
    public void A_hub_is_named_by_its_vendor_code_or_its_global_code()
    {
        IQueryable<VendorGlobalCode> codes = new VendorGlobalCode[]
        {
            new("170", "HUB"), new("129", "FACTORY"), new("300", "TWIN"), new("301", "TWIN"), new("400", "DRY"),
        }.AsPolarsQueryable();
        Dictionary<string, Lane> lanes = new() { ["170"] = Lanes["v"], ["129"] = Lanes["v"], ["300"] = Lanes["v"], ["301"] = Lanes["v"] };

        Assert.Equal("170", FclSimulation.ResolveHub("170", codes, lanes));
        Assert.Equal("170", FclSimulation.ResolveHub("HUB", codes, lanes));
        Assert.Contains("neither", Assert.Throws<ArgumentException>(() => FclSimulation.ResolveHub("NOPE", codes, lanes)).Message);
        Assert.Contains("300, 301", Assert.Throws<ArgumentException>(() => FclSimulation.ResolveHub("TWIN", codes, lanes)).Message);
        Assert.Contains("no sea charges", Assert.Throws<ArgumentException>(() => FclSimulation.ResolveHub("DRY", codes, lanes)).Message);
    }

    private static FclOutcome Jump(FclPolicy policy, bool neverFly, Dictionary<string, AirLane>? air, double bridgeTo = 1, double? maxAirKg = null)
    {
        // 35 days by sea (5 weeks), 7 by air: from week 10 the safety stock jumps from 12 to 60, which the sea brings only in week 14.
        FclItem[] items = [new("a", "1", "v", 35, 100, 50, 200, 1, "v", NeverFly: neverFly, FastLead: 7)];
        const int weeks = 30;
        IReadOnlyDictionary<(string, string), WeekPlan>[] plans =
            [.. Enumerable.Range(0, weeks).Select(k => new Dictionary<(string, string), WeekPlan> { [("a", "1")] = new([.. Enumerable.Repeat(6.0, 12)], k < 10 ? 12 : 60) })];
        Dictionary<(string, string), double[]> demand = new() { [("a", "1")] = [.. Enumerable.Repeat(6.0, weeks)] };
        Dictionary<string, Lane> lanes = Lanes.ToDictionary(l => l.Key, l => l.Value with { Domestic = 35_000 });
        return FclSimulation.Simulate(items, plans, demand, lanes, new(), policy, warmup: 5, air: air, mrp: new() { BridgeTo = bridgeTo }, maxAirKg: maxAirKg);
    }

    [Theory]
    [InlineData(FclPolicy.Today)]
    [InlineData(FclPolicy.Pooled)]
    [InlineData(FclPolicy.Consolidated)]
    public void What_falls_short_before_the_sea_flies_unless_it_may_never_fly(FclPolicy policy)
    {
        Dictionary<string, AirLane> air = new() { ["v"] = new(20_000, 300) };

        FclOutcome flies = Jump(policy, false, air), grounded = Jump(policy, true, air), seaOnly = Jump(policy, false, null);

        Assert.True(flies.AirShipments > 0 && flies.AirKg > 0, $"{flies}");
        // A week's bridges are one air shipment: base and chargeable kilograms, and its customs and delivery.
        Assert.Equal(flies.AirShipments * 20_000.0 + flies.AirKg * 300, flies.AirFreight, 6);
        Assert.Equal((0L, 0.0), (grounded.AirShipments, grounded.AirFreight));
        Assert.Equal((0L, 0.0), (seaOnly.AirShipments, seaOnly.AirFreight));
        Assert.Equal(grounded.Freight, seaOnly.Freight, 6);
        // Flying keeps the stock up where the sea is late.
        Assert.True(flies.Served >= seaOnly.Served, $"{flies}\n{seaOnly}");
        Assert.Equal(flies.Domestic - seaOnly.Domestic - flies.AirShipments * 35_000.0, flies.Shipments * 35_000.0 - seaOnly.Shipments * 35_000.0, 6);
    }

    [Theory]
    [InlineData(FclPolicy.Today)]
    [InlineData(FclPolicy.Consolidated)]
    public void Bridged_to_zero_less_flies_and_the_sea_brings_the_rest(FclPolicy policy)
    {
        Dictionary<string, AirLane> air = new() { ["v"] = new(20_000, 300) };

        FclOutcome full = Jump(policy, false, air), half = Jump(policy, false, air, 0.5), zero = Jump(policy, false, air, 0);

        // The jump in the safety stock leaves the stock above zero: to the safety stock it flies, to half of it less (as
        // shipped today; consolidated, the lines brought early cover it), to zero nothing does.
        Assert.True(full.AirKg > half.AirKg && (half.AirKg > 0 || policy == FclPolicy.Consolidated), $"{full}\n{half}");
        Assert.Equal((0L, 0.0), (zero.AirShipments, zero.AirKg));
        Assert.Equal(Jump(policy, false, null).Freight, zero.Freight, 6);
    }

    [Fact]
    public void A_bridge_heavier_than_may_fly_goes_by_sea()
    {
        Dictionary<string, AirLane> air = new() { ["v"] = new(20_000, 300) };

        // The jump's bridges are tens of pieces of 100 kg: under a limit of a tonne some fly, under 100 kg none does.
        FclOutcome tonne = Jump(FclPolicy.Today, false, air, maxAirKg: 1_000), light = Jump(FclPolicy.Today, false, air, maxAirKg: 100);

        Assert.True(tonne.AirKg > 0 && tonne.AirKg <= Jump(FclPolicy.Today, false, air).AirKg, $"{tonne}");
        Assert.Equal((0L, 0.0), (light.AirShipments, light.AirKg));
        Assert.Equal(Jump(FclPolicy.Today, false, null).Freight, light.Freight, 6);
    }

    [Fact]
    public void Air_is_charged_by_the_greater_of_weight_and_volume()
    {
        AirLane lane = new(1_000, 10);

        Assert.Equal(1_000 + 10 * 100.0, lane.Cost(100, 100)); // 100 kg in 0.1 m³: weight
        Assert.Equal(1_000 + 10 * 167.0, lane.Cost(100, 1_000)); // 100 kg in 1 m³: 167 chargeable
    }

    [Fact]
    public void Dear_stock_is_not_brought_early()
    {
        FclOutcome pooled = Play(FclPolicy.Pooled, 50_000), consolidated = Play(FclPolicy.Consolidated, 50_000);

        Assert.Equal(0, consolidated.Containers);
        Assert.Equal(pooled.Freight, consolidated.Freight);
    }

    private static PrepareStats Prepared(string item, string vendor, double days, DateOnly at) => new(item, vendor, "1", days, 0, days, days, days, days, 5, at);

    [Fact]
    public void Items_ship_on_the_hub_lane_by_its_route_where_it_has_one_natively()
    {
        DateOnly asOf = new(2025, 7, 18);
        // "block" comes from the hub and a factory by sea, "bar" from the factory only; "filter" is of a line not consolidated.
        TransportStats[] transport =
        [
            new("hub", "Vessel", "1", 30, 2, 30, 30, 35, 30, 9, 40, 12_000, asOf),
            new("factory", "Vessel", "1", 20, 2, 20, 20, 25, 20, 9, 15, 17_000, asOf),
        ];
        RouteMasters masters = new(
            new[] { new TransportPreference("block", "1", "hub", "Vessel", 1, 5, 0.5, asOf, asOf) }.AsPolarsQueryable(),
            new[] { new ItemWeight("block", "factory", 4), new ItemWeight("bar", "factory", 40), new ItemWeight("filter", "hub", 1) }.AsPolarsQueryable(),
            transport.AsPolarsQueryable(), Array.Empty<VendorLeadTime>().AsPolarsQueryable(),
            // Each item's prepare time from each vendor: a lead time is a route's.
            new PrepareStats[]
            {
                Prepared("block", "hub", 10, asOf), Prepared("block", "factory", 20, asOf), Prepared("bar", "factory", 5, asOf), Prepared("filter", "hub", 10, asOf),
            }.AsPolarsQueryable(),
            new[] { new WarehouseItem("block", "1", 40, 0), new WarehouseItem("bar", "1", 25, 0), new WarehouseItem("filter", "1", 40, 0) }.AsPolarsQueryable());
        IQueryable<ItemGoods> goods = new ItemGoods[]
        {
            new("block", "HEAVY", "C21", "BLOCK", 4, 20_000), new("bar", "HEAVY", "A13", "LONG BAR", 40, 50_000), new("filter", "LIGHT", "500", "FILTER", 1, 3_000),
        }.AsPolarsQueryable();
        IQueryable<ItemPlace> places = new[] { new ItemPlace("block", "1"), new ItemPlace("bar", "1"), new ItemPlace("filter", "1") }.AsPolarsQueryable();

        IQueryable<FclItem> query = FclSimulation.Items(places, masters, goods, Array.Empty<WarehouseOrdering>().AsPolarsQueryable(), LotSizingTests.Rules, "hub");
        Dictionary<string, FclItem> items = query.ToList().ToDictionary(i => i.ITEMNUM);

        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        Assert.Equal(["bar", "block"], items.Keys.Order());
        // The block by the hub's route, though the factory's is cheaper; the bar by its own, on the hub's lane.
        Assert.Equal(("hub", "hub"), (items["block"].VendorCode, items["block"].RouteVendor));
        Assert.Equal(("hub", "factory"), (items["bar"].VendorCode, items["bar"].RouteVendor));
        // The bar in the hub's lead time (30 days by sea, 10 to prepare), not its factory's 25 days.
        Assert.Equal((40L, 40L), (items["block"].SeaLead, items["bar"].SeaLead));
    }
}
