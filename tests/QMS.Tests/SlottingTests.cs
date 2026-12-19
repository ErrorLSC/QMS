using QMS.Core.Bins;

namespace QMS.Tests;

public sealed class SlottingTests
{
    private static readonly DateOnly Friday = new(2025, 7, 18);

    private static HomedItem Item(string name, string bin, double? kg, long orders = 0, double pieces = 1) => new(name, name, bin, kg, pieces, orders);

    /// <summary>Each item on orders of its own, but for those of <paramref name="together"/>.</summary>
    private static BinMap Map(Bin[] bins, HomedItem[] items, params (string Order, string Item)[] together) => new(
        Friday, "5", bins, [.. items.Where(i => i.Quantity > 0).Select(i => new BinStock(i.WLOC, i.ITEMNUM, i.IDESC, i.Quantity, 1))], [], [], items,
        [.. items.Where(i => together.All(t => t.Item != i.ITEMNUM)).SelectMany(i => Enumerable.Range(0, (int)i.OrdersYear).Select(n => new BinMap.OnOrder($"{i.ITEMNUM}{n}", i.ITEMNUM))),
            .. together.Select(t => new BinMap.OnOrder(t.Order, t.Item))], [], 0);

    /// <summary>A tall rack of three columns, first level and above.</summary>
    private static readonly Bin[] Rack = [.. Enumerable.Range(1, 3).SelectMany(c => new[] { new Bin("5", $"R{c}", c, 0, 0.9), new Bin("5", $"R{c}up", c, 0, 3.3) })];

    private static string Show(SlotMove m) => $"{m.Why} {m.Item.ITEMNUM} {m.From}>{m.To}{(m.Other == null ? "" : $" after {m.Other.ITEMNUM}>{m.OtherTo}")} {m.Trucks}";

    [Fact]
    public void Light_goods_come_down_even_seldom_picked_and_heavy_ones_go_up_to_make_room()
    {
        // R3 is free: the filter, picked more, takes it. The hose, never picked, takes the pump's place, the heavy goods picked least; the pump takes the bin the filter left.
        SlotPlan plan = Slotting.Of(Map(Rack, [Item("filter", "R1up", 0.2, 24), Item("hose", "R2up", 2), Item("motor", "R1", 60, 9), Item("pump", "R2", 40, 1), Item("drill", "R3up", 80)]));
        Assert.Equal(["Lift filter R1up>R3 24", "Lift hose R2up>R2 after pump>R1up 0"], plan.Moves.Select(Show));
        Assert.Equal((2, 0, 0, 24L, (double?)null), (plan.LightUp.Count, plan.NoRoom, plan.Unknown, plan.TrucksYear, plan.MetresYear));
    }

    [Fact]
    public void Nothing_goes_up_heavier_than_what_lies_there_nor_out_of_a_shared_bin_nor_of_unknown_weight()
    {
        HomedItem hose = Item("hose", "R1up", 2, 3), crate = Item("crate", "R1", 50);
        Bin[] one = [.. Rack.Where(b => b.X == 1)];
        Assert.Equal(1, Slotting.Of(Map(one, [hose, crate])).NoRoom); // 50 kg where 2 lie now
        Bin[] two = [.. Rack.Where(b => b.X <= 2)];
        HomedItem drill = Item("drill", "R2up", 60), full = Item("full", "R2", 5);
        Assert.Equal(["Lift hose R1up>R1 after crate>R1up 3"], Slotting.Of(Map(two, [hose, crate, drill, full])).Moves.Select(Show));
        // The crate is not alone: it stays, and the hose shares a bin with light goods only, as bins here hold two.
        SlotMove shared = Assert.Single(Slotting.Of(Map(two, [hose, crate, drill, full, Item("bolt", "R1", 1)])).Moves);
        Assert.Equal(("Lift hose R1up>R2 3", 1), (Show(shared), shared.Residents));
        Assert.Equal(1, Slotting.Of(Map(two, [hose, drill, Item("safe", "R2", 90), Item("bolt", "R2", 1), crate, Item("nut", "R1", 1)])).NoRoom); // never beside heavy goods
        SlotPlan unknown = Slotting.Of(Map(two, [Item("thing", "R1up", null, 5), drill]));
        Assert.Equal((0, 0, 1), (unknown.Moves.Count, unknown.LightUp.Count, unknown.Unknown));
        Assert.Equal(["Lift crate R1up>R1 0"], Slotting.Of(Map(one, [Item("crate", "R1up", 15)]), liftKg: 15).Moves.Select(Show)); // as much as one may lift here
    }

    [Fact]
    public void What_is_picked_often_comes_nearer_within_racks_of_its_kind()
    {
        Bin pick = new("5", "PICK", 0, 0, 1, BinMap.PickingPoint);
        Bin[] bins = [pick, new("5", "near", 1, 0, 1), new("5", "far", 20, 0, 1), new("5", "free", 10, 0, 1), .. Rack.Select(b => b with { Y = 1 })];
        // 12 orders of seal at 40 m there and back, 1 of plug at 2: changed over, 12 x 38 less 38. The racks by the picking point are free and not for them.
        SlotPlan plan = Slotting.Of(Map(bins, [Item("seal", "far", 0.1, 12), Item("plug", "near", 0.1, 1)]));
        SlotMove move = Assert.Single(plan.Moves);
        Assert.Equal(("Walk seal far>near after plug>far 0", 418.0, 482.0), (Show(move), move.Metres, plan.MetresYear!.Value));

        // Ordered together, the plug is better off by the seal than where it is.
        (string, string)[] both = [.. Enumerable.Range(0, 12).SelectMany(n => new[] { ($"o{n}", "seal"), ($"o{n}", "plug") })];
        Bin[] apart = [pick, new("5", "west", 10, 0, 1), new("5", "west2", 11, 0, 1), new("5", "north", 0, 15, 1)];
        SlotMove joined = Assert.Single(Slotting.Of(Map(apart, [Item("seal", "west", 0.1, 12), Item("plug", "north", 0.1, 12)], both)).Moves);
        Assert.Equal(("Walk plug north>west2 0", 12 * (50 - 22.0)), (Show(joined), joined.Metres));
        Assert.Empty(Slotting.Of(Map(bins, [Item("seal", "far", 0.1, 9)])).Moves); // too seldom
    }

    [Fact]
    public void Goods_without_a_bin_go_near_goods_alike_where_there_is_room()
    {
        // Filters of line P lie on the shelves at 10 m, bolts of line Q at 30; the racks hold motors, one above bears 200 kg.
        Bin[] shelves = [.. new[] { 10, 11, 12, 30, 31 }.Select(x => new Bin("5", $"S{x}", x, 5, 1))];
        static HomedItem Of(string name, string bin, double kg, string word, string line) => new(name, word, bin, kg, 1, 0, line, line);
        HomedItem[] homes = [Of("f1", "S10", 0.5, "FILTER, OIL", "P"), Of("f2", "S10", 0.6, "FILTER", "P"), Of("f3", "S11", 0.4, "FILTER", "P"), Of("q1", "S30", 0.5, "BOLT", "Q"), Of("q2", "S30", 0.5, "BOLT", "Q"),
            Of("m1", "R1", 60, "MOTOR", "P"), Of("m2", "R2up", 200, "MOTOR", "P")];
        BinMap map = Map([.. shelves, .. Rack], homes);
        static PlacelessItem New(string word, double? kg, string line) => new("new", word, kg, line, line, 2, 0, 0);

        Placing filter = new PutAway(map).Of(New("FILTER, AIR", 0.5, "P"));
        Assert.Equal(["f1", "f2", "f3"], filter.Alike.Take(3).Select(a => a.ITEMNUM).Order());
        // The filters' bin S10 is as full as any; S12 beside them is free; where that is promised to another, S11 is shared.
        Assert.Equal(("S12", Slotting.Shelf, 0), (filter.Choices[0].WLOC, filter.Choices[0].Kind, filter.Choices[0].Residents));
        BinChoice shared = new PutAway(map, taken: ["S12"]).Of(New("FILTER, AIR", 0.5, "P")).Choices[0];
        Assert.Equal(("S11", 1), (shared.WLOC, shared.Residents));
        Assert.Equal("S31", new PutAway(map).Of(New("BOLT", 0.5, "Q")).Choices[0].WLOC);

        // A motor of 90 kg goes up, two of them where 200 lie now; one of 150 kg, two of them, stays below.
        Assert.Equal(Slotting.Above, new PutAway(map).Of(New("MOTOR", 90, "P")).Choices[0].Kind);
        Assert.All(new PutAway(map).Of(New("MOTOR", 150, "P")).Choices, c => Assert.NotEqual(Slotting.Above, c.Kind));

        // A heavy filter is not for the shelves, though its likes lie there; one of which nothing is known gets no advice.
        Assert.All(new PutAway(map).Of(New("FILTER", 40, "P")).Choices, c => Assert.Contains(c.Kind, new[] { Slotting.Rack, Slotting.Above }));
        Assert.Empty(new PutAway(map).Of(new("new", null, null, null, null, 1, 0, 0)).Choices);

        // Several: what the first takes is not free for the next.
        PlacelessItem[] three = [New("FILTER", 0.5, "P") with { ITEMNUM = "n1" }, New("FILTER", 0.5, "P") with { ITEMNUM = "n2" }, New("FILTER", 0.5, "P") with { ITEMNUM = "n3" }];
        List<Placing> all = new PutAway(map).All(three);
        Assert.Equal(["S12", "S11", "S12"], all.Select(p => p.Choices[0].WLOC)); // S11 is full then
        Assert.Empty(new PutAway(Map(shelves, [])).Of(New("FILTER", 1, "P")).Choices); // nothing to go by
    }
}
