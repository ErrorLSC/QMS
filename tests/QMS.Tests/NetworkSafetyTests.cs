using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Network;

namespace QMS.Tests;

public sealed class NetworkSafetyTests
{
    private static readonly DateOnly AsOf = new(2025, 7, 18);

    private static IQueryable<Supply> Nothing => Array.Empty<Supply>().AsPolarsQueryable();

    private static SupplyLane Lane(string from, string to) => new(from, to, "v", "Truck", 0, 0);

    private static ItemSafety Stock(string warehouse, double dynamic, double? final = null) => new("i", warehouse, 0.9, dynamic, final ?? dynamic, AsOf);

    private static Dictionary<string, (double Dynamic, double Final)> Net(SupplyLane[] lanes, ItemSafety[] echelon, ItemSafety[] own, params WarehouseItem[] items)
    {
        IQueryable<ItemSafety> query = NetworkSafety.Netted(echelon.AsPolarsQueryable(), own.AsPolarsQueryable(), items.AsPolarsQueryable(), NetworkSafety.Supplies(items.AsPolarsQueryable(), lanes.AsPolarsQueryable()), Nothing);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        return query.ToList().ToDictionary(s => s.Warehouse, s => (s.DynamicSafetyStock, s.FinalSafetyStock));
    }

    private static WarehouseItem At(string warehouse, long? lead = 30, long? manual = 0) => new("i", warehouse, lead, manual);

    [Fact]
    public void A_warehouse_holds_what_those_it_supplies_do_not_and_no_less_than_its_own_customers_need()
    {
        SupplyLane[] lanes = [Lane("main", "b1"), Lane("main", "b2")];
        ItemSafety[] echelon = [Stock("main", 20), Stock("b1", 5), Stock("b2", 4, final: 9)];

        // 20 less 5 and 4; the 9 set by hand at b2 are not taken off.
        Assert.Equal(new() { ["main"] = (11, 11), ["b1"] = (5, 5), ["b2"] = (4, 9) }, Net(lanes, echelon, [Stock("main", 8), Stock("b1", 5), Stock("b2", 4)], At("main"), At("b1"), At("b2")));
        // Its own customers need 13: what lies at the branches does not serve them.
        Assert.Equal((13, 13), Net(lanes, echelon, [Stock("main", 13)], At("main"), At("b1"), At("b2"))["main"]);
        // Nobody asks for it at the main warehouse; and by hand no less than 15 are kept there.
        Assert.Equal((11, 15), Net(lanes, echelon, [], At("main", manual: 15), At("b1"), At("b2"))["main"]);
        // The branches hold more than the whole needs: nothing is left, and not less.
        Assert.Equal((0, 0), Net(lanes, [Stock("main", 6), Stock("b1", 5), Stock("b2", 4)], [], At("main"), At("b1"), At("b2"))["main"]);
        // An item its source does not keep is not its to cover.
        Assert.Equal((20, 20), Net([Lane("main", "b1"), Lane("yard", "b1")], [Stock("main", 20)], [Stock("main", 1)], At("main"))["main"]);
    }

    [Fact]
    public void Through_three_levels_each_takes_off_only_what_is_next_below()
    {
        Dictionary<string, (double, double)> held = Net(
            [Lane("a", "b"), Lane("b", "c")], [Stock("a", 30), Stock("b", 18), Stock("c", 7)], [Stock("a", 2), Stock("b", 3), Stock("c", 7)], At("a"), At("b"), At("c"));

        Assert.Equal(new() { ["a"] = (12, 12), ["b"] = (11, 11), ["c"] = (7, 7) }, held); // 30 in all, the whole chain's
    }

    [Fact]
    public void A_supplied_warehouse_waits_a_share_of_its_sources_lead_time()
    {
        IQueryable<WarehouseItem> items =
            new[] { At("main", 35), At("b1", 3), At("b2", null), new WarehouseItem("own", "b1", 3, 0), new WarehouseItem("unknown", "main", null, 0), new WarehouseItem("unknown", "b1", 3, 0) }.AsPolarsQueryable();
        IQueryable<Supply> supplies = NetworkSafety.Supplies(items, new[] { Lane("main", "b1"), Lane("main", "b2") }.AsPolarsQueryable());
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", supplies.Explain());
        IQueryable<WarehouseItem> query = NetworkSafety.Waiting(items, supplies, Nothing, 0.1);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());

        Assert.Equal(
            [("i", "b1", 7L), ("i", "b2", null), ("i", "main", 35L), ("own", "b1", 3L), ("unknown", "b1", 3L), ("unknown", "main", null)], // 3 + 3.5, a day begun
            query.ToList().Select(w => (w.ITEMNUM, w.Warehouse, w.WLEAD)).Order());
        Assert.Equal(38, NetworkSafety.Waiting(items, supplies, new[] { new Supply("i", "main", "b1", 35) }.AsPolarsQueryable(), 0.1).ToList().Single(w => (w.ITEMNUM, w.Warehouse) == ("i", "b1")).WLEAD);
    }

    [Fact]
    public void The_branch_covers_the_whole_chain_where_that_takes_less_than_the_source_for_its_customers()
    {
        static string[] Through(Supply[] supplies, double main, double own, double lane, double whole, double? service = 0.9, double? branch = 0.9)
        {
            ItemSafety[] short_ = [Stock("main", main), .. supplies.Select(s => Stock(s.ToWarehouse, lane) with { RecommendedServiceLevel = branch })];
            ItemSafety[] long_ = [Stock("main", main), .. supplies.Select(s => Stock(s.ToWarehouse, whole) with { RecommendedServiceLevel = branch })];
            IQueryable<Supply> query = NetworkSafety.Through(
                supplies.AsPolarsQueryable(), short_.AsPolarsQueryable(), long_.AsPolarsQueryable(), new[] { Stock("main", own) with { RecommendedServiceLevel = service } }.AsPolarsQueryable());
            Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
            return [.. query.ToList().Select(s => $"{s.FromWarehouse}>{s.ToWarehouse}").Order()];
        }
        Supply one = new("i", "main", "b1", 35), two = new("i", "main", "b2", 35), below = new("i", "b1", "c", 3);

        Assert.Equal(["main>b1"], Through([one], main: 20, own: 1, lane: 8, whole: 21)); // 13 more at the branch, 19 at the source
        Assert.Empty(Through([one], main: 20, own: 15, lane: 8, whole: 21)); // 5 at the source
        Assert.Empty(Through([one], main: 20, own: 5, lane: 8, whole: 21)); // 15: less, but not clearly
        Assert.Equal(["main>b1"], Through([one], main: 0, own: 0, lane: 8, whole: 21, service: null)); // idle at the source
        Assert.Empty(Through([one], main: 20, own: 0, lane: 0, whole: 0, service: null, branch: null)); // at the branch too: pooled, or nobody held it
        Assert.Empty(Through([one, two], main: 20, own: 1, lane: 8, whole: 21)); // two share what the source holds
        Assert.Empty(Through([one with { SourceDays = null }], main: 20, own: 1, lane: 8, whole: 21)); // no telling how long the chain is
        Assert.Equal(["main>b1"], Through([one, below], main: 20, own: 1, lane: 8, whole: 21)); // from the head of the chain only

        // The source then keeps what its own customers need, whatever is left of its echelon's.
        WarehouseItem[] items = [At("main", 35), At("b1", 38)];
        Dictionary<string, ItemSafety> held = NetworkSafety.Netted(
            new[] { Stock("main", 30), Stock("b1", 21) }.AsPolarsQueryable(), new[] { Stock("main", 1), Stock("b1", 21) }.AsPolarsQueryable(), items.AsPolarsQueryable(),
            new[] { one }.AsPolarsQueryable(), new[] { one }.AsPolarsQueryable()).ToList().ToDictionary(s => s.Warehouse);
        Assert.Equal((1, 21), (held["main"].DynamicSafetyStock, held["b1"].DynamicSafetyStock));
    }

    [Theory]
    [InlineData(9, false)] // sold as much at the main warehouse: pooled there
    [InlineData(0.1, true)] // hardly: the branch covers the whole chain
    public void The_same_customers_are_covered_once(double atMain, bool through)
    {
        // 20 weeks, the main warehouse's lead time 35 days, the lane's 6.
        DemandLine[] own =
        [
            .. Enumerable.Range(0, 20).Select(ago => new DemandLine("i", "main", AsOf.AddDays(-7 * ago), ago % 5 == 0 ? atMain : 0)),
            .. Enumerable.Range(0, 20).Select(ago => new DemandLine("i", "b1", AsOf.AddDays(-7 * ago), ago % 3 == 0 ? 9 : 0)),
        ];
        DemandLine[] echelon = [.. own, .. own.Where(l => l.Warehouse == "b1").Select(l => l with { Warehouse = "main" })];
        DemandClass[] classes = [.. new[] { "main", "b1" }.Select(w => new DemandClass("i", w, "Intermittent Demand", 0, 0, 1, null, null, "Active", AsOf))];
        DemandClass[] idle = [.. classes.Select(c => c.Warehouse == "main" ? c with { ActivityLevel = "Inactive" } : c)];
        IQueryable<ItemCost> costs = new[] { new ItemCost("i", 100) }.AsPolarsQueryable();
        IQueryable<Replacement> none = Array.Empty<Replacement>().AsPolarsQueryable();
        Dictionary<string, double> Of(DemandLine[] lines, long lead) => SafetyStock.Of(
                lines.AsPolarsQueryable(), none, classes.AsPolarsQueryable(), costs, new[] { At("main", 35), At("b1", lead) }.AsPolarsQueryable(), AsOf)
            .ToList().ToDictionary(s => s.Warehouse, s => s.DynamicSafetyStock);
        Dictionary<string, double> Held(DemandClass[] asked)
        {
            using DataFrame netted = NetworkSafety.Of(
                [Lane("main", "b1")], own.AsPolarsQueryable(), echelon.AsPolarsQueryable(), none, asked.AsPolarsQueryable(), classes.AsPolarsQueryable(), costs,
                new[] { At("main", 35), At("b1", 6) }.AsPolarsQueryable(), AsOf);
            return netted.AsQueryable<ItemSafety>().ToList().ToDictionary(s => s.Warehouse, s => s.DynamicSafetyStock);
        }

        Dictionary<string, double> held = Held(classes), alone = Of(own, 6), pooled = Of(echelon, 10); // 6 + 3.5 days
        if (through) Assert.Equal((alone["main"], Of(own, 41)["b1"]), (held["main"], held["b1"]));
        else
        {
            Assert.Equal(pooled["b1"], held["b1"]);
            Assert.Equal(Math.Max(pooled["main"] - pooled["b1"], alone["main"]), held["main"], 6);
        }
        // Kept for nobody of its own, the main warehouse lets the branch cover the chain, however much its few orders vary.
        Assert.Equal((0, Of(own, 41)["b1"]), (Held(idle)["main"], Held(idle)["b1"]));
    }
}
