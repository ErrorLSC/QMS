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
            .. together.Select(t => new BinMap.OnOrder(t.Order, t.Item))]);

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
        Assert.Equal(1, Slotting.Of(Map(two, [hose, crate, drill, full, Item("bolt", "R1", 1)])).NoRoom); // the crate is not alone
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
}
