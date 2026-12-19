using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Network;

namespace QMS.Tests;

public sealed class NetworkSafetyTests
{
    private static readonly DateOnly AsOf = new(2025, 7, 18);

    private static SupplyLane Lane(string from, string to) => new(from, to, "v", "Truck", 0, 0);

    private static ItemSafety Stock(string warehouse, double dynamic, double? final = null) => new("i", warehouse, 0.9, dynamic, final ?? dynamic, AsOf);

    private static Dictionary<string, (double Dynamic, double Final)> Net(SupplyLane[] lanes, ItemSafety[] echelon, ItemSafety[] own, params WarehouseItem[] items)
    {
        IQueryable<ItemSafety> query = NetworkSafety.Netted(echelon.AsPolarsQueryable(), own.AsPolarsQueryable(), items.AsPolarsQueryable(), lanes.AsPolarsQueryable());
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
        IQueryable<WarehouseItem> query = NetworkSafety.Waiting(
            new[] { At("main", 35), At("b1", 3), At("b2", null), new WarehouseItem("own", "b1", 3, 0), new WarehouseItem("unknown", "main", null, 0), new WarehouseItem("unknown", "b1", 3, 0) }.AsPolarsQueryable(),
            new[] { Lane("main", "b1"), Lane("main", "b2") }.AsPolarsQueryable(), 0.1);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());

        Assert.Equal(
            [("i", "b1", 7L), ("i", "b2", null), ("i", "main", 35L), ("own", "b1", 3L), ("unknown", "b1", 3L), ("unknown", "main", null)], // 3 + 3.5, a day begun
            query.ToList().Select(w => (w.ITEMNUM, w.Warehouse, w.WLEAD)).Order());
    }

    [Fact]
    public void The_same_customers_are_covered_once()
    {
        // The main warehouse's customers ask for a little, the branch's for much: 20 weeks, the lead times 35 and 6 days.
        DemandLine[] own =
        [
            .. Enumerable.Range(0, 20).Select(ago => new DemandLine("i", "main", AsOf.AddDays(-7 * ago), ago % 5 == 0 ? 2 : 0)),
            .. Enumerable.Range(0, 20).Select(ago => new DemandLine("i", "b1", AsOf.AddDays(-7 * ago), ago % 3 == 0 ? 9 : 0)),
        ];
        DemandLine[] echelon = [.. own, .. own.Where(l => l.Warehouse == "b1").Select(l => l with { Warehouse = "main" })];
        DemandClass[] classes = [.. new[] { "main", "b1" }.Select(w => new DemandClass("i", w, "Intermittent Demand", 0, 0, 1, null, null, "Active", AsOf))];
        WarehouseItem[] items = [At("main", 35), At("b1", 6)];
        IQueryable<ItemCost> costs = new[] { new ItemCost("i", 100) }.AsPolarsQueryable();
        IQueryable<Replacement> none = Array.Empty<Replacement>().AsPolarsQueryable();
        Dictionary<string, double> Of(DemandLine[] lines, WarehouseItem[] at) => SafetyStock.Of(lines.AsPolarsQueryable(), none, classes.AsPolarsQueryable(), costs, at.AsPolarsQueryable(), AsOf)
            .ToList().ToDictionary(s => s.Warehouse, s => s.DynamicSafetyStock);

        using DataFrame netted = NetworkSafety.Of([Lane("main", "b1")], own.AsPolarsQueryable(), echelon.AsPolarsQueryable(), none, classes.AsPolarsQueryable(), costs, items.AsPolarsQueryable(), AsOf);
        Dictionary<string, double> held = netted.AsQueryable<ItemSafety>().ToList().ToDictionary(s => s.Warehouse, s => s.DynamicSafetyStock);

        Dictionary<string, double> whole = Of(echelon, [At("main", 35), At("b1", 10)]), alone = Of(own, items); // 6 + 3.5 days: two weeks begun
        Assert.Equal(whole["b1"], held["b1"]);
        Assert.True(whole["main"] - whole["b1"] > alone["main"]);
        Assert.Equal(whole["main"] - whole["b1"], held["main"], 6);
        Assert.Equal(whole["main"], held.Values.Sum(), 6); // once
    }
}
