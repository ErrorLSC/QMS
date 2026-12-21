using Microsoft.Data.Sqlite;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Scenarios;
using QMS.Core.Storage;

namespace QMS.Tests;

/// <summary>A planner's safety stock floor: a reason, an end, and the ERP's WSAFE as its other side.</summary>
public sealed class SafetyFloorTests : IDisposable
{
    private static readonly DateOnly July18 = new(2025, 7, 18), August1 = new(2025, 8, 1);

    private readonly string _root = Directory.CreateTempSubdirectory("qms-floor-").FullName;

    private string File => Path.Combine(_root, "overrides.db");

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        Directory.Delete(_root, recursive: true);
    }

    /// <summary>a: WSAFE 2; b: none; c: 9 (left by a floor since ended); d: 7 (no planner ever kept one).</summary>
    private static RawTables Master() => new(
        ("IWI", DataFrame.From<WarehouseOrdering>([new("a", "1", 30, 2, 5, 1), new("b", "1", 20, null, 1, 1), new("c", "1", 20, 9, 1, 1), new("d", "1", 20, 7, 1, 1)])));

    private static ScenarioOverlay Floor(string item, string value, string? note = "customer project") => new("IWI", item, "1", null, null, Overlays.SafetyFloor, value, note);

    private long Published(params ScenarioOverlay[] cells)
    {
        ScenarioStore scenarios = new(File);
        Scenario s = scenarios.Create($"floors {Guid.NewGuid():N}", null, "planner");
        using (RawTables master = Master()) scenarios.Set(s.Id, cells, master, "planner");
        scenarios.Published(s.Id, new(July18, new Dictionary<string, long?>(), "planner", DateTime.UtcNow), 0, "planner");
        return s.Id;
    }

    [Fact]
    public void A_floor_needs_a_reason_holds_half_a_year_is_asked_of_the_erp_and_its_end_asks_the_erp_to_clear_it_once()
    {
        using (RawTables master = Master())
        {
            OverlayException refused = Assert.Throws<OverlayException>(() => new ScenarioStore(File).Set(new ScenarioStore(File).Create("no reason", null, "planner").Id, [Floor("a", "50", null)], master, "planner"));
            Assert.Contains("IWI[a, 1].WSAFE: a reason is required.", refused.Problems);
        }
        long id = Published(Floor("a", "50"));
        ScenarioOverlay[] cells = [.. new ScenarioStore(File).Overlays(id).Select(o => o.Overlay)];
        ProductionOverrides overrides = new(File);
        ProductionOverride made = Assert.Single(overrides.Make(id, cells, July18, ProductionOverrides.DefaultDays, "planner"));
        Assert.Equal((July18, July18.AddDays(ProductionOverrides.FloorDays - 1), "1"), (made.From, made.Until, made.Cell.Warehouse));
        ChangeRequests requests = new(File);
        using (RawTables master = Master())
            Assert.Equal(["IWI[a, 1].WSAFE 2 -> 50 pending"], requests.Raise(id, cells, master, "planner").Select(r => $"{r.Cell.Cell} {r.Before} -> {r.Requested} {r.State}"));
        Assert.Equal("50", Assert.Single(overrides.ValidOn(August1), Overlays.IsFloor).Value);

        // Ended: a floor of nothing for the runs after, and the ERP asked to clear what it was asked to hold, which it never took.
        overrides.End(made.Id, August1, "planner", "the project is over");
        Assert.Equal("0", Assert.Single(overrides.ValidOn(August1), Overlays.IsFloor).Value);
        Assert.Equal(["2 -> 50 withdrawn", "50 -> 0 pending"], requests.List(id).Select(r => $"{r.Before} -> {r.Requested} {r.State}"));
        Assert.Equal(0, requests.ClearEndedFloors(August1.AddDays(1), "planner")); // once
        Assert.DoesNotContain(overrides.ValidOn(July18.AddDays(-1)), Overlays.IsFloor); // not before it began

        // One that runs out is cleared by the first publication of a day after it.
        long other = Published(Floor("b", "4"));
        overrides.Make(other, [.. new ScenarioStore(File).Overlays(other).Select(o => o.Overlay)], July18, 30, "planner", floorDays: 10);
        Assert.Equal(0, requests.ClearEndedFloors(July18.AddDays(9), "planner"));
        Assert.Equal(1, requests.ClearEndedFloors(July18.AddDays(10), "planner"));
    }

    [Fact]
    public void A_run_takes_the_planners_floor_over_the_erps_and_an_ended_one_leaves_what_the_erp_still_holds_aside()
    {
        using RawTables master = Master();
        ScenarioWarehouse store = new(master, [Floor("a", "50"), Floor("c", "0", "floor of scenario 's' ended")]);
        using Sources source = new(store);

        IQueryable<SafetyFloor> floors = source.Floors();
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", floors.Explain());
        Assert.Equal(["a 50 planner", "b 0 ", "c 0 ", "d 7 erp"], floors.ToList().OrderBy(f => f.ITEMNUM).Select(f => $"{f.ITEMNUM} {f.Floor} {f.Source}"));
        // What the safety stock, new products and MRP read as the floor.
        Assert.Equal(["a 50", "b ", "c 0", "d 7"], source.WarehouseItems().ToList().OrderBy(w => w.ITEMNUM).Select(w => $"{w.ITEMNUM} {w.WSAFE}"));
        Assert.Equal(["a 50", "b ", "c 0", "d 7"], source.Orderings().ToList().OrderBy(w => w.ITEMNUM).Select(w => $"{w.ITEMNUM} {w.WSAFE}"));
    }
}
