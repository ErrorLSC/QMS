using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.LeadTime;
using QMS.Core.Route;

namespace QMS.Tests;

public sealed class FclSimulationTests
{
    // One lane: LCL 12,000 a shipment and 40,000 a ton; a box at 7.5 t's LCL charge.
    private static readonly Dictionary<string, Lane> Lanes = new() { ["v"] = new(12_000, 40_000, 12_000 + 40_000 * 7.5) };

    private static FclOutcome Play(FclPolicy policy, double valuePerKg)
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
        return FclSimulation.Simulate(items, plans, demand, Lanes, new(), policy, warmup: 5);
    }

    [Fact]
    public void Pooling_saves_the_base_charges_and_consolidation_fills_boxes_when_holding_is_cheap()
    {
        FclOutcome perLine = Play(FclPolicy.PerLine, 2), pooled = Play(FclPolicy.Pooled, 2), consolidated = Play(FclPolicy.Consolidated, 2);

        Assert.All(new[] { perLine, pooled, consolidated }, o => Assert.Equal(1.0, o.FillRate));
        Assert.Equal(perLine.Lines, pooled.Lines);
        Assert.True(pooled.Shipments < perLine.Shipments && pooled.Freight < perLine.Freight, $"{perLine}\n{pooled}");
        Assert.Equal(0, pooled.Boxes);
        Assert.True(consolidated.Boxes > 0, $"{consolidated}");
        Assert.True(consolidated.Cost < pooled.Cost, $"{pooled}\n{consolidated}");
    }

    [Fact]
    public void Dear_stock_is_not_brought_early()
    {
        FclOutcome pooled = Play(FclPolicy.Pooled, 50_000), consolidated = Play(FclPolicy.Consolidated, 50_000);

        Assert.Equal(0, consolidated.Boxes);
        Assert.Equal(pooled.Freight, consolidated.Freight);
    }

    [Fact]
    public void Items_ship_on_the_hub_lane_by_its_route_where_it_has_one_natively()
    {
        DateOnly asOf = new(2025, 7, 18);
        // "bit" comes from the hub and a factory by sea, "rod" from the factory only; "filter" is MRS, not sea-only.
        TransportStats[] transport =
        [
            new("hub", "Vessel", "1", 30, 2, 30, 30, 35, 30, 9, 40, 12_000, asOf),
            new("factory", "Vessel", "1", 20, 2, 20, 20, 25, 20, 9, 15, 17_000, asOf),
        ];
        RouteMasters masters = new(
            new[] { new TransportPreference("bit", "1", "hub", "Vessel", 1, 5, 0.5, asOf, asOf) }.AsPolarsQueryable(),
            new[] { new ItemWeight("bit", "factory", 4), new ItemWeight("rod", "factory", 40), new ItemWeight("filter", "hub", 1) }.AsPolarsQueryable(),
            transport.AsPolarsQueryable(), Array.Empty<VendorLeadTime>().AsPolarsQueryable(), Array.Empty<PrepareStats>().AsPolarsQueryable(),
            new[] { new WarehouseItem("bit", "1", 40, 0), new WarehouseItem("rod", "1", 40, 0), new WarehouseItem("filter", "1", 40, 0) }.AsPolarsQueryable());
        IQueryable<ItemGoods> goods = new ItemGoods[]
        {
            new("bit", "RDT", "371", "BUTTON BIT", 4, 20_000), new("rod", "RDT", "362", "DRILL ROD", 40, 50_000), new("filter", "MRS", "500", "FILTER", 1, 3_000),
        }.AsPolarsQueryable();
        IQueryable<ItemPlace> places = new[] { new ItemPlace("bit", "1"), new ItemPlace("rod", "1"), new ItemPlace("filter", "1") }.AsPolarsQueryable();

        IQueryable<FclItem> query = FclSimulation.Items(places, masters, goods, Array.Empty<WarehouseOrdering>().AsPolarsQueryable(), "hub");
        Dictionary<string, FclItem> items = query.ToList().ToDictionary(i => i.ITEMNUM);

        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        Assert.Equal(["bit", "rod"], items.Keys.Order());
        // The bit by the hub's route, though the factory's is cheaper; the rod by its own, on the hub's lane.
        Assert.Equal(("hub", "hub"), (items["bit"].VendorCode, items["bit"].RouteVendor));
        Assert.Equal(("hub", "factory"), (items["rod"].VendorCode, items["rod"].RouteVendor));
    }
}
