using Microsoft.Data.Sqlite;
using QMS.Core.Bins;
using QMS.Core.Decisions;
using QMS.Core.Fcl;
using Polars.CSharp.Linq;

namespace QMS.Tests;

public sealed class BinSizesTests
{
    private static readonly DateOnly Friday = new(2025, 7, 18);

    private static Bin At(string name, double x, double y, double z) => new("5", name, x, y, z);

    private static string Show(BinSize s) => FormattableString.Invariant($"{s.Kind} {s.Width}x{s.Depth}x{s.Height}{(s.AlongY ? " along Y" : "")}{(s.Share > 1 ? $" /{s.Share}" : "")}{(s.Measured ? " measured" : "")}");

    [Fact]
    public void A_place_is_the_middle_of_its_bin_so_the_next_ones_say_how_big_it_is()
    {
        Bin[] bins =
        [
            // Shelves back to back, 0.5 m deep, bays of 1.8 m, levels of 0.45; three boxes share the last place.
            .. from x in new[] { 6.0, 7.8 } from y in new[] { 10.1, 10.6 } from z in new[] { 0.45, 0.9, 1.35 } select At($"S{x}|{y}|{z}", x, y, z),
            At("b1", 9.6, 10.1, 0.45), At("b2", 9.6, 10.1, 0.45), At("b3", 9.6, 10.1, 0.45),
            // A rack along the wall, a pallet of 1.2 m each, two levels; the shelves are 5 m away.
            .. from y in new[] { 20.0, 21.2, 22.4 } from z in new[] { 0.9, 2.7 } select At($"R{y}|{z}", 0.8, y, z),
            // Two drawer cabinets of 22 slots.
            .. from x in new[] { 5.0, 5.9 } from n in Enumerable.Range(1, 22) select At($"D{x}|{n}", x, 4.4, 1),
        ];
        Dictionary<string, BinSize> sizes = BinSizes.Of(bins);
        Assert.Equal("shelf 1.8x0.5x0.45", Show(sizes["S6|10.1|0.9"]));
        Assert.Equal(405, sizes["S6|10.1|0.9"].Litres, 6);
        Assert.Equal("box 1.8x0.5x0.9 /3", Show(sizes["b1"])); // nothing above it: from the floor and as much again
        Assert.Equal("rack 1.2x1x1.8 along Y", Show(sizes["R21.2|0.9"]));
        Assert.Equal("rack above 1.2x1x1.8 along Y", Show(sizes["R21.2|2.7"]));
        Assert.Equal("drawer 0.9x0.5x1 /22", Show(sizes["D5|1"]));

        // What somebody looked at comes first: the size of the bin itself, its kind or both.
        BinMeasure Say(string code, string? kind, double? w = null, double? d = null, double? h = null, string warehouse = "5") => new(warehouse, code, kind, w, d, h, "planner", DateTime.UnixEpoch);
        sizes = BinSizes.Of(bins, [Say("D5|1", null, 0.3, 0.4, 0.1), Say("b1", "shelf"), Say("S6|10.1|0.9", "rack", warehouse: "6"), Say("R21.2|2.7", "rack")]);
        Assert.Equal("drawer 0.3x0.4x0.1 measured", Show(sizes["D5|1"]));
        Assert.Equal(12, sizes["D5|1"].Litres, 6);
        Assert.Equal(["shelf", "shelf", "rack above"], new[] { "b1", "S6|10.1|0.9", "R21.2|2.7" }.Select(b => sizes[b].Kind));
        Assert.Empty(BinSizes.Of([]));
    }

    [Fact]
    public void What_lies_in_a_bin_fits_it_so_an_estimate_too_big_is_put_right()
    {
        Dictionary<string, BinSize> sizes = new() { ["S"] = new("S", "shelf", 1, 1, 0.1, false, 1, false), ["T"] = new("T", "shelf", 1, 1, 1, false, 1, false) }; // 100 and 1,000 litres
        Dictionary<string, double> fitted = BinSizes.Fitted(
            [new("S", "bolt", null, 40, 0), new("S", "nut", null, 10, 0), new("T", "nut", null, 1, 0), new("T", "seal", null, 5, 0)], sizes,
            new Dictionary<string, double> { ["bolt"] = 4, ["nut"] = 4, ["seal"] = 2, ["far"] = 7 }); // 200 litres in S
        Assert.Equal([("bolt", 2.0), ("far", 7.0), ("nut", 2.0), ("seal", 2.0)], fitted.Select(f => (f.Key, f.Value)).Order());
    }

    private static BinMap Map(Bin[] bins, HomedItem[] homes, Dictionary<string, double> litres) => new(
        Friday, "5", bins, [.. homes.Select(h => new BinStock(h.WLOC, h.ITEMNUM, h.IDESC, h.Quantity, 1))], [], [], homes, [], [], 0, BinSizes.Of(bins), litres);

    [Fact]
    public void Goods_go_only_where_there_is_room_for_all_of_them()
    {
        // Shelves of 405 litres, 1.8 m apart, and racks of 2,160.
        Bin[] bins = [.. Enumerable.Range(0, 4).SelectMany(i => new[] { At($"S{i}", 6 + 1.8 * i, 10, 0.45), At($"S{i}b", 6 + 1.8 * i, 10.5, 0.45), At($"S{i}up", 6 + 1.8 * i, 10, 0.9) }),
            .. Enumerable.Range(0, 3).SelectMany(i => new[] { At($"R{i}", 0.8, 20 + 1.2 * i, 0.9), At($"R{i}up", 0.8, 20 + 1.2 * i, 2.7) })];
        static HomedItem Filter(string name, string bin, double pieces) => new(name, "FILTER", bin, 1, pieces, 0, "P", "P");
        BinMap map = Map(bins, [Filter("f1", "S0", 60), Filter("f2", "S1", 10), Filter("f3", "S1", 1)], new() { ["f1"] = 5, ["f2"] = 5, ["f3"] = 5 }); // S0 holds 300 of 405
        static PlacelessItem New(double pieces) => new("new", "FILTER", 1, "P", "P", pieces, 0, 0);

        Assert.DoesNotContain(new PutAway(map).Of(New(10)).Choices, c => c.WLOC == "S0"); // 350 of 405 would be fuller than 8 in 10
        Assert.All(new PutAway(map).Of(New(70)).Choices, c => Assert.Equal((Slotting.Shelf, 0, true), (c.Kind, c.Residents, c.Fits))); // 350 litres fill one alone
        BinChoice big = new PutAway(map).Of(New(200)).Choices[0]; // 1,000 litres: no shelf takes them
        Assert.Equal((Slotting.Rack, true), (big.Kind, big.Fits));
        Assert.Equal(1_000 / 2_160.0, big.Full!.Value, 6);
        Assert.All(new PutAway(map).Of(New(900)).Choices, c => Assert.Equal((Slotting.Rack, false), (c.Kind, c.Fits))); // 4,500: none takes all, the roomiest are named
        List<Placing> both = new PutAway(map).All([New(200) with { ITEMNUM = "n1" }, New(300) with { ITEMNUM = "n2" }]);
        Assert.NotEqual(both[0].Choices[0].WLOC, both[1].Choices[0].WLOC); // together they would be too full

        // A light item upstairs comes down only where it fits: 2,000 litres into a rack of 2,160, not 2,500.
        HomedItem hose = new("hose", "HOSE", "R0up", 2, 100, 5);
        Bin[] rack = [.. bins.Where(b => b.WLOC.StartsWith('R'))];
        Assert.Single(Slotting.Of(Map(rack, [hose], new() { ["hose"] = 20 })).Moves);
        BinMap full = Map(rack, [hose], new() { ["hose"] = 25 });
        Assert.Equal(1, Slotting.Of(full).NoRoom);
    }

    [Fact]
    public void A_measure_is_said_anew_and_taken_back()
    {
        string root = Path.Combine(Path.GetTempPath(), $"qms-measures-{Guid.NewGuid():N}");
        Directory.CreateDirectory(root);
        try
        {
            BinMeasures measures = new(Path.Combine(root, "overrides.db"));
            measures.Set("5", ["a", "b"], "drawer", null, "planner");
            measures.Set("5", ["b"], null, (0.3, 0.4, 0.1), "planner");
            Assert.Equal([("a", "drawer", null), ("b", null, 0.4)], measures.Now().Select(m => (m.Code, m.Kind, m.Depth)));
            measures.Set("5", ["a"], null, null, "planner");
            Assert.Equal(["b"], measures.Now().Select(m => m.Code));
            Assert.Throws<ArgumentException>(() => measures.Set("5", ["a"], "cave", null, "planner"));
            Assert.Throws<ArgumentException>(() => measures.Set("5", ["a"], null, (0, 1, 1), "planner"));
        }
        finally
        {
            SqliteConnection.ClearAllPools();
            Directory.Delete(root, recursive: true);
        }
    }

    [Fact]
    public void The_items_volumes_are_kept_for_those_with_a_weight()
    {
        ItemGoods[] goods = [new("a", "P", "G", "SEAL", 2, 1), new("b", "P", "G", "NUT", null, 1), new("c", "P", "H", "BOLT", null, 1)];
        IQueryable<ItemVolume> volumes = Cargo.Volumes(goods.AsPolarsQueryable(), new CargoRules([], [], null, GrossFactor: 1.5, OtherDensity: 300), Friday);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", volumes.Explain());
        Assert.Equal([new ItemVolume("a", 3, 10, Cargo.FromMaster, Friday), new ItemVolume("b", 3, 10, Cargo.FromGroup, Friday)], volumes.ToList());
    }
}
