using Microsoft.Data.Sqlite;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Decisions;
using QMS.Core.Eta;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.LeadTime;
using QMS.Core.Route;
using QMS.Core.Scenarios;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class PrepareOverrideTests : IDisposable
{
    private static readonly DateOnly July11 = new(2025, 7, 11), July18 = new(2025, 7, 18);

    private readonly string _root = Directory.CreateTempSubdirectory("qms-prepare-").FullName;

    private string File => Path.Combine(_root, "overrides.db");

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        Directory.Delete(_root, recursive: true);
    }

    private sealed record Vendor(string VendorCode, string TransportMode, long? TransportLeadTimeDays, string? IS_ACTIVE, string? GlobalCode);

    private static RawTables Master() => new(("VENDOR_MASTER", DataFrame.From<Vendor>([new("v", "Truck", 0, "Y", "V"), new("v", "Air", 5, "Y", "V"), new("w", "Truck", 0, "Y", "W")])),
        ("IIM", DataFrame.From<ItemKey>([new("a"), new("b")])));

    private static ScenarioOverlay Days(string vendor, string days, string? note = "fewer orders, slower service", string? item = null) => new(Overlays.VendorPrepare, item, null, vendor, null, Overlays.PrepareDays, days, note);

    private static readonly PrepareStats[] Stats = [new("a", "v", "1", 14, 2, 13, 15, 20, 14, 5, July18), new("b", "w", "1", 10, 1, 10, 10, 12, 10, 4, July18)];

    private static IQueryable<PrepareOverride> Manual => new[] { new PrepareOverride("v", 240, "scenario 's': why") }.AsPolarsQueryable();

    [Fact]
    public void A_vendors_prepare_days_come_before_every_measured_tier_and_say_why()
    {
        ItemSupply[] supplies = [new("a", "v", "1"), new("a", "v", "2"), new("new", "v", "1"), new("b", "w", "1")];
        IQueryable<ItemPrepare> query = RouteLeadTimes.Prepare(supplies.AsPolarsQueryable(), Stats.AsPolarsQueryable(), Manual);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());

        Assert.Equal(
            [("a", "1", 240.0, "Override (scenario 's': why)"), ("a", "2", 240, "Override (scenario 's': why)"), ("b", "1", 10, "Stats"), ("new", "1", 240, "Override (scenario 's': why)")],
            query.ToList().Select(p => (p.ITEMNUM, p.Warehouse, p.Days!.Value, p.Source)).Order());
        Assert.Equal([15.0, 15, 15, 10], RouteLeadTimes.Prepare(supplies.AsPolarsQueryable(), Stats.AsPolarsQueryable()).ToList().OrderBy(p => p.VendorCode).Select(p => p.Days!.Value));
    }

    [Fact]
    public void An_items_own_come_before_its_vendors_and_leave_the_others_alone()
    {
        ItemSupply[] supplies = [new("a", "v", "1"), new("new", "v", "1"), new("a", "w", "1"), new("b", "w", "1")];
        PrepareOverride own = new("v", 240, "slow", "a"), all = new("v", 30, "all");
        string[] Of(params PrepareOverride[] manual)
        {
            IQueryable<ItemPrepare> query = RouteLeadTimes.Prepare(supplies.AsPolarsQueryable(), Stats.AsPolarsQueryable(), manual.AsPolarsQueryable());
            Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
            return [.. query.ToList().Select(p => $"{p.ITEMNUM} {p.VendorCode} {p.Days} {p.Source} {p.Why}".Trim()).Order(StringComparer.Ordinal)];
        }
        // The same item from another vendor, and the vendor's other items, keep what was measured.
        Assert.Equal(["a v 240 Override (slow) slow", "a w 10 VendorStats", "b w 10 Stats", "new v 15 VendorStats"], Of(own));
        Assert.Equal(["a v 240 Override (slow) slow", "a w 10 VendorStats", "b w 10 Stats", "new v 30 Override (all) all"], Of(own, all));
    }

    [Fact]
    public void The_routes_take_them()
    {
        RouteMasters masters = new(
            new[] { new TransportPreference("a", "1", "v", "Truck", 1, 5, 1, July11, July18), new TransportPreference("b", "1", "v", "Truck", 1, 5, 1, July11, July18) }.AsPolarsQueryable(),
            new[] { new ItemWeight("a", "v", 1), new ItemWeight("b", "v", 1) }.AsPolarsQueryable(), Array.Empty<TransportStats>().AsPolarsQueryable(),
            new[] { new VendorLeadTime("v", "Truck", 2) }.AsPolarsQueryable(), Stats.AsPolarsQueryable(),
            new[] { new WarehouseItem("a", "1", 30, 0), new WarehouseItem("b", "1", 30, 0) }.AsPolarsQueryable(),
            PrepareOverrides: new[] { new PrepareOverride("v", 240, "slow", "a") }.AsPolarsQueryable());
        IQueryable<RouteCandidate> query = Routes.Candidates(new[] { new ItemPlace("a", "1"), new ItemPlace("b", "1") }.AsPolarsQueryable(), masters);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        Assert.Equal([("a", 240L, 242L, "Override (slow)"), ("b", 15, 17, "VendorStats")],
            query.ToList().Select(r => (r.ITEMNUM, r.PrepareDays, r.LeadDays, r.PrepareSource)).Order());
    }

    [Fact]
    public void The_ETAs_that_count_the_prepare_days_say_they_are_overridden()
    {
        DateOnly ordered = new(2025, 7, 1), invoiced = new(2025, 7, 10);
        OpenLine Line(string line, string item, double left, double moving = 0, DateOnly? shipped = null) => new("p", line, item, "1", "v", 10, left, moving, ordered, shipped, "Truck", null);
        EtaData data = new(
            // Single; its rest, nothing of the line known shipped; its rest after a shipment; on its way; another item.
            new[] { Line("1", "a", 10), Line("2", "a", 4), Line("3", "a", 4), Line("4", "a", 10, 10, invoiced), Line("5", "b", 10) }.AsPolarsQueryable(),
            Array.Empty<SmartLeadTime>().AsPolarsQueryable(), Array.Empty<BatchProfile>().AsPolarsQueryable(), Array.Empty<DeliveryBehavior>().AsPolarsQueryable(),
            Array.Empty<TransportStats>().AsPolarsQueryable(), new[] { new VendorLeadTime("v", "Truck", 2) }.AsPolarsQueryable(), Array.Empty<WarehouseItem>().AsPolarsQueryable(),
            new[] { new Delivery("p", "3", "v", "1", "a", invoiced, invoiced.AddDays(2), 9, 2, "Truck", 6) }.AsPolarsQueryable(),
            Prepare: Stats.AsPolarsQueryable(), PrepareOverrides: new[] { new PrepareOverride("v", 240, "slow", "a") }.AsPolarsQueryable());
        IQueryable<EtaRow> query = Etas.Of(data, July18);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());

        Assert.Equal(
            ["1 2026-02-28 prepare Override (slow), transport VendorMaster", "2-1 2026-02-28 prepare Override (slow), transport VendorMaster",
             "3-1 2025-07-19 transport VendorMaster", "4 2025-07-12 transport VendorMaster", "5 2025-07-18 transport VendorMaster"],
            query.ToList().Select(r => $"{r.POLINE} {r.ETA_Date:yyyy-MM-dd} {r.LeadTimeSource}"));
    }

    [Fact]
    public void The_smart_lead_time_takes_them_for_each_of_its_measures()
    {
        TransportPreference[] came = [new("a", "1", "v", "Truck", 1, 5, 1, July11, July18), new("b", "1", "w", "Truck", 1, 4, 1, July11, July18)];
        VendorLeadTime[] set = [new("v", "Truck", 2), new("w", "Truck", 2)];
        IQueryable<SmartLeadTime> Of(IQueryable<PrepareOverride>? manual) => SmartLeadTimes.Of(
            came.AsPolarsQueryable(), Stats.AsPolarsQueryable(), Array.Empty<TransportStats>().AsPolarsQueryable(), set.AsPolarsQueryable(), July18, null, manual);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", Of(Manual).Explain());
        SmartLeadTime[] with = [.. Of(Manual).ToList()], without = [.. Of(null).ToList()];

        SmartLeadTime a = with.Single(s => s.ITEMNUM == "a");
        Assert.Equal((242.0, 242.0, 242.0, 242.0, 240.0), (a.MeanLeadTime, a.ModeLeadTime, a.Q60LeadTime, a.Q90LeadTime, a.Q60PrepDays));
        Assert.Equal("prepare Override (scenario 's': why), transport VendorMaster", a.LeadTimeSource);
        Assert.Equal((16.0, 15.0, 17.0, 22.0), Measures(without.Single(s => s.ITEMNUM == "a")));
        Assert.Equal(without.Single(s => s.ITEMNUM == "b"), with.Single(s => s.ITEMNUM == "b"));

        static (double?, double?, double?, double?) Measures(SmartLeadTime s) => (s.MeanLeadTime, s.ModeLeadTime, s.Q60LeadTime, s.Q90LeadTime);
    }

    [Fact]
    public void Prepare_days_name_a_vendor_of_the_master_data_in_whole_days_and_say_why()
    {
        using RawTables master = Master();
        Assert.Empty(Overlays.Check([Days("v", "240")], master));
        Assert.Contains("VENDOR_MASTER has no such row", Assert.Single(Overlays.Check([Days("x", "240")], master)));
        Assert.Contains("a reason is required", Assert.Single(Overlays.Check([Days("v", "240", " ")], master)));
        Assert.Contains("not a whole number", Assert.Single(Overlays.Check([Days("v", "8 months")], master)));
        Assert.Contains("below 0", Assert.Single(Overlays.Check([Days("v", "-1")], master)));
        Assert.Contains("TransportMode not one of them", Assert.Single(Overlays.Check([Days("v", "240") with { TransportMode = "Truck" }], master)));
        Assert.Empty(Overlays.Check([Days("v", "240", item: "a"), Days("v", "30")], master)); // two cells
        Assert.Contains("IIM has no item x", Assert.Single(Overlays.Check([Days("v", "240", item: "a"), Days("v", "240", item: "x")], master)));
        Assert.Contains("ITEMNUM missing", Assert.Single(Overlays.Check([Days("v", "240", item: " ")], master)));
        Assert.False(ChangeRequests.Requested(Days("v", "240"))); // the ERP keeps none: nothing to ask of it
    }

    private long Published(params ScenarioOverlay[] cells)
    {
        ScenarioStore scenarios = new(File);
        Scenario s = scenarios.Create($"published {Guid.NewGuid():N}", null, "planner");
        using (RawTables master = Master()) scenarios.Set(s.Id, cells, master, "planner");
        scenarios.Published(s.Id, new(July11, new Dictionary<string, long?>(), "planner", DateTime.UtcNow), 0, "planner");
        return s.Id;
    }

    [Fact]
    public void Published_they_hold_for_their_validity_and_then_the_measured_again()
    {
        ScenarioOverlay truck = new("VENDOR_MASTER", null, null, "v", "Truck", "TransportLeadTimeDays", "3", "new carrier");
        long id = Published(Days("v", "240"), truck, Days("v", "300", item: "a"));
        ProductionOverrides overrides = new(File);
        Assert.Equal(3, overrides.Make(id, [.. new ScenarioStore(File).Overlays(id).Select(o => o.Overlay)], July11, 60, "planner").Count);

        using RawTables master = Master();
        string[] Taken(DateOnly day)
        {
            using Sources source = new(new LakeStore(new PlanLake(Path.Combine(_root, "lake")), master, day) { Standing = overrides.ValidOn(day) });
            return [.. source.PrepareOverrides().ToList().OrderBy(p => p.PrepareDays).Select(p => $"{p.VendorCode}{p.ITEMNUM} {p.PrepareDays} {p.Why[(p.Why.IndexOf("until", StringComparison.Ordinal))..]}")];
        }
        Assert.Equal(["v 240 until 2025-09-08: fewer orders, slower service", "va 300 until 2025-09-08: fewer orders, slower service"], Taken(July18));
        Assert.Empty(Taken(new(2025, 9, 9)));

        foreach (ProductionOverride o in overrides.List().Where(o => o.Cell.Table == Overlays.VendorPrepare)) overrides.End(o.Id, July18, "planner", "the vendor has caught up");
        Assert.Empty(Taken(July18));
        Assert.Single(overrides.ValidOn(July18)); // the transport days hold still

        // A scenario's own value comes before the production one.
        LakeStore scenario = new(new PlanLake(Path.Combine(_root, "lake")), new ScenarioWarehouse(master, [Days("v", "90", "trial")], "own"), July11, "scenario-9") { Standing = overrides.ValidOn(July11) };
        using Sources own = new(scenario);
        // That of one item is another cell: it stands beside it, and comes before it for that item.
        Assert.Equal([(null, 90L), ("a", 300)], own.PrepareOverrides().ToList().OrderBy(p => p.PrepareDays).Select(p => (p.ITEMNUM, p.PrepareDays)));
        Assert.Equal("scenario 'own': trial", own.PrepareOverrides().ToList().Single(p => p.ITEMNUM == null).Why);
    }

    [Fact]
    public void A_file_of_before_keeps_its_cells_and_overrides_and_they_stay_frozen()
    {
        using (SqliteConnection before = new($"Data Source={File}"))
        {
            before.Open();
            foreach (string migration in OverridesFile.Migrations.Take(21)) OverridesFile.Execute(before, migration);
            OverridesFile.Execute(before, """
                INSERT INTO scenario VALUES (1, 'old', NULL, 'computed', 'p', '2025-07-11 08:00:00.000', '2025-07-11 08:00:00.000');
                INSERT INTO scenario_overlay VALUES (7, 1, 'VENDOR_MASTER', NULL, NULL, 'v', 'Truck', 'TransportLeadTimeDays', '3', 'n', 'p', '2025-07-11 08:00:00.000');
                INSERT INTO scenario_publish VALUES (1, '2025-07-11', 3, 'p', '2025-07-11 08:00:00.000');
                INSERT INTO production_override VALUES (5, 1, 'VENDOR_MASTER', NULL, NULL, 'v', 'Truck', 'TransportLeadTimeDays', '3', 'n', '2025-07-11', '2025-08-09', 'p',
                    '2025-07-11 08:00:00.000', '2025-07-20', 'p', 'over');
                PRAGMA user_version = 21;
                """);
        }

        KeptOverlay cell = Assert.Single(new ScenarioStore(File).Overlays(1));
        Assert.Equal((7L, "3", "n"), (cell.Id, cell.Overlay.Value, cell.Overlay.Note));
        ProductionOverride kept = Assert.Single(new ProductionOverrides(File).List());
        Assert.Equal((5L, "3", new DateOnly(2025, 7, 20), "over"), (kept.Id, kept.Cell.Value, kept.EndedOn, kept.EndNote));
        using SqliteConnection now = new OverridesFile(File).Open();
        foreach ((string sql, string why) in new[]
        {
            ("DELETE FROM scenario_overlay", "is published"), ("UPDATE scenario_overlay SET value = '9'", "is published"),
            ("INSERT INTO scenario_overlay SELECT 8, scenario_id, 'VENDOR_PREPARE', NULL, NULL, 'v', NULL, 'PrepareDays', '240', 'n', 'p', set_at, NULL FROM scenario_overlay", "is published"),
            ("DELETE FROM production_override", "never deleted"), ("UPDATE production_override SET end_note = 'x'", "kept as it was"),
            ("INSERT INTO production_override (scenario_id, table_name, VendorCode, column_name, value, valid_from, valid_until, created_by, created_at) "
                + "VALUES (1, 'VENDOR_PREPARE', 'v', 'PrepareDays', '240', '2025-07-11', '2025-08-09', 'p', 'now')", "CHECK"), // no reason
        })
            Assert.Contains(why, Assert.Throws<SqliteException>(() => OverridesFile.Execute(now, sql)).Message);
    }
}
