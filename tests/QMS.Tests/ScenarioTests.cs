using Microsoft.Data.Sqlite;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Planning;
using QMS.Core.Route;
using QMS.Core.Scenarios;
using QMS.Core.Storage;

namespace QMS.Tests;

public sealed class ScenarioTests : IDisposable
{
    private sealed record Kind(string ITEMNUM, string Warehouse, string? DemandType, long? WeeksWithDemand);

    private sealed record Change(string ITEMNUM, string Warehouse, string FIELD_NAME, string? OLD_VALUE, string? NEW_VALUE, DateTime CHANGE_DATE, string? CHANGE_REASON);

    private sealed record Vendor(string VendorCode, string TransportMode, long? TransportLeadTimeDays, string? IS_ACTIVE, string? GlobalCode);

    private sealed record Order(string ITEMNUM, string Warehouse, string VendorCode, string TransportMode, long OrderQty);

    private static readonly DateOnly July11 = new(2025, 7, 11), July18 = new(2025, 7, 18);
    private static readonly DeltaRules Rules = new(["ITEMNUM", "Warehouse"], Monitored: ["DemandType"]);

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"qms-scenario-{Guid.NewGuid():N}");
    private string Lake => Path.Combine(_root, "lake");
    private string File => Path.Combine(_root, "overrides.db");

    public ScenarioTests() => Directory.CreateDirectory(_root);

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        Directory.Delete(_root, recursive: true);
    }

    /// <summary>Master data of two items, two warehouses' rows, two vendors.</summary>
    private static RawTables Master() => new(
        ("IWI", DataFrame.From<WarehouseOrdering>([new("a", "1", 30, 2, 5, 1), new("b", "1", 20, null, 1, 1), new("a", "2", 40, 0, 1, 1)])),
        ("IIM", DataFrame.From<Weighed>([new("a", "v", 1.5), new("b", "v", null)])),
        ("VENDOR_MASTER", DataFrame.From<Vendor>([new("v", "Vessel", 30, "Y", "G"), new("v", "Air", 7, "Y", "G")])));

    private static ScenarioOverlay Iwi(string item, string warehouse, string column, string value) => new("IWI", item, warehouse, null, null, column, value);

    // ---------------------------------------------------------------- overlays over the master data

    [Fact]
    public void Overlays_replace_only_their_cells_keep_the_types_and_a_read_without_the_key()
    {
        using RawTables master = Master();
        ScenarioWarehouse laid = new(master,
        [
            Iwi("a", "1", "WSAFE", "9"), Iwi("b", "1", "WLEAD", "14"),
            new("IIM", "b", null, null, null, "NETWEIGHT_KG", "2.25"),
            new("VENDOR_MASTER", null, null, "v", "Air", "IS_ACTIVE", "N"),
        ]);

        using (DataFrame iwi = laid.Read("IWI", "ITEMNUM", "Warehouse", "WLEAD", "WSAFE"))
        {
            // A safety stock floor is not laid over IWI: the run takes it as a floor (Sources.Floors), WSAFE stays the ERP's.
            Assert.Equal(["a 1 30 2", "b 1 14 ", "a 2 40 0"], iwi.AsQueryable<WarehouseItem>().ToList().Select(r => $"{r.ITEMNUM} {r.Warehouse} {r.WLEAD} {r.WSAFE}"));
            using PolarsSchema schema = iwi.Schema;
            Assert.Equal(DataType.Int64.ToString(), schema["WSAFE"].ToString());
        }
        // A read that leaves the key out gets no key, and a read of columns no overlay sets is the warehouse's.
        using (DataFrame weights = laid.Read("IIM", "NETWEIGHT_KG"))
            Assert.Equal(["NETWEIGHT_KG"], weights.Columns);
        using (DataFrame weights = laid.Read("IIM", "ITEMNUM", "NETWEIGHT_KG"))
            Assert.Equal(["a 1.5", "b 2.25"], weights.AsQueryable<ItemWeight2>().ToList().Select(w => $"{w.ITEMNUM} {w.NETWEIGHT_KG}"));
        using (DataFrame vendors = laid.Read("VENDOR_MASTER"))
            Assert.Equal(["Vessel Y G", "Air N G"], vendors.AsQueryable<Vendor>().ToList().Select(v => $"{v.TransportMode} {v.IS_ACTIVE} {v.GlobalCode}"));
        using (DataFrame codes = laid.Read("VENDOR_MASTER", "VendorCode", "GlobalCode"))
            Assert.Equal(["VendorCode", "GlobalCode"], codes.Columns);
    }

    private sealed record Weighed(string ITEMNUM, string? IVEND, double? NETWEIGHT_KG);

    private sealed record ItemWeight2(string ITEMNUM, double? NETWEIGHT_KG);

    [Fact]
    public void Every_wrong_overlay_is_named_and_none_is_set()
    {
        using RawTables master = Master();
        ScenarioStore store = new(File);
        Scenario s = store.Create("wrongs", null, "planner");

        OverlayException refused = Assert.Throws<OverlayException>(() => store.Set(s.Id,
        [
            new("IIM", "a", null, null, null, "ISCST", "1"),             // the cost is finance's
            new("DPS", "a", null, null, null, "TYPE", "x"),               // not master data a scenario changes
            new("IWI", "a", null, null, null, "WSAFE", "1"),              // the warehouse missing
            new("IIM", "a", "1", null, null, "NETWEIGHT_KG", "1"),        // a key IIM does not have
            Iwi("zz", "1", "WSAFE", "1"),                                 // no such row
            Iwi("a", "1", "MOQ", "2.5"),                                  // not whole
            Iwi("b", "1", "WLEAD", "-3"),                                 // below 0
            new("VENDOR_MASTER", null, null, "v", "Air", "IS_ACTIVE", "yes"),
            Iwi("a", "2", "WLOTS", "4"), Iwi("a", "2", "WLOTS", "6"),    // one cell twice
            Iwi("b", "1", "WSAFE", "3") with { Note = "project" },        // right, but not set with the rest
        ], master, "planner"));

        Assert.Equal(9, refused.Problems.Count);
        Assert.Contains(refused.Problems, p => p.StartsWith("IIM[a].ISCST:", StringComparison.Ordinal));
        Assert.Contains(refused.Problems, p => p == "IWI[zz, 1].WSAFE: IWI has no such row.");
        Assert.Contains(refused.Problems, p => p.StartsWith("IWI[a, 2].WLOTS: set 2 times", StringComparison.Ordinal));
        Assert.Empty(store.Overlays(s.Id));
    }

    [Fact]
    public void A_cell_set_again_takes_the_new_value_and_an_edit_puts_a_run_scenario_back_to_draft()
    {
        using RawTables master = Master();
        ScenarioStore store = new(File);
        Scenario s = store.Create("safety up", "what if", "planner");

        Assert.Equal(1, store.Set(s.Id, [Iwi("a", "1", "WSAFE", "5") with { Note = "project" }], master, "planner"));
        Assert.Equal(0, store.Set(s.Id, [Iwi("a", "1", "WSAFE", " 7 ") with { Note = "more" }], master, "planner"));
        KeptOverlay kept = Assert.Single(store.Overlays(s.Id));
        Assert.Equal(("7", "more"), (kept.Overlay.Value, kept.Overlay.Note));

        Scenario before = store.Find("safety up")!;
        store.Ran(s.Id, before.ChangedAt, new(July11, new Dictionary<string, long?> { [MrpTable.Name] = 1, [DemandTypeTable.Log] = null }, "planner", DateTime.UtcNow));
        Assert.Equal(ScenarioStore.Computed, store.Find($"{s.Id}")!.State);
        Assert.Equal(new long?[] { null, 1 }, store.LastRun(s.Id)!.MainSnapshots.OrderBy(t => t.Key).Select(t => t.Value));

        store.Set(s.Id, [Iwi("b", "1", "MOQ", "10")], master, "planner");
        Assert.Equal(ScenarioStore.Draft, store.Find(s.Name)!.State);
        Assert.Equal(1, store.Remove(s.Id, [Iwi("b", "1", "MOQ", "")]));
        Assert.Single(store.Overlays(s.Id));

        // A run begun is a draft until it is recorded: one that fails halfway never passes for the run before.
        store.Ran(s.Id, store.Running(s.Id).ChangedAt, new(July11, new Dictionary<string, long?>(), "planner", DateTime.UtcNow));
        Assert.Equal(ScenarioStore.Computed, store.Find(s.Name)!.State);
        store.Running(s.Id);
        Assert.Equal(ScenarioStore.Draft, store.Find(s.Name)!.State);

        // A run that began before an edit leaves the scenario in draft: it does not show the edit.
        store.Ran(s.Id, before.ChangedAt, new(July11, new Dictionary<string, long?>(), "planner", DateTime.UtcNow));
        Assert.Equal(ScenarioStore.Draft, store.Find(s.Name)!.State);

        store.Discard(s.Id);
        Assert.Throws<InvalidOperationException>(() => store.Set(s.Id, [Iwi("a", "1", "WSAFE", "1")], master, "planner"));
        Assert.Empty(store.List());
        Assert.Single(store.List(discarded: true));
        Assert.Throws<ArgumentException>(() => store.Create("safety up", null, "planner"));
        Assert.Throws<ArgumentException>(() => store.Create("42", null, "planner"));
    }

    [Fact]
    public void The_files_checks_agree_with_what_a_scenario_may_set()
    {
        ScenarioStore store = new(File);
        Scenario s = store.Create("raw", null, "planner");
        using SqliteConnection connection = new($"Data Source={File}");
        connection.Open();
        string Insert(string table, string? item, string? warehouse, string? vendor, string? mode, string column) =>
            $"""
            INSERT INTO scenario_overlay (scenario_id, table_name, ITEMNUM, Warehouse, VendorCode, TransportMode, column_name, value, note, set_by, set_at)
            VALUES ({s.Id}, '{table}', {Q(item)}, {Q(warehouse)}, {Q(vendor)}, {Q(mode)}, '{column}', '1', 'why', 'x', '2025-07-18 00:00:00.000')
            """;
        static string Q(string? v) => v == null ? "NULL" : $"'{v}'";
        void Run(string sql)
        {
            using SqliteCommand command = connection.CreateCommand();
            command.CommandText = sql;
            command.ExecuteNonQuery();
        }

        foreach (OverlayTable table in Overlays.Tables)
            foreach (string column in table.Columns)
                Run(Insert(table.Name, table.Key.Contains("ITEMNUM") ? "a" : null, table.Key.Contains("Warehouse") ? "1" : null,
                    table.Key.Contains("VendorCode") ? "v" : null, table.Key.Contains("TransportMode") ? "Air" : null, column));
        foreach (string wrong in new[]
        {
            Insert("IIM", "a", null, null, null, "ISCST"),
            Insert("IWI", "a", null, null, null, "WSAFE"),
            Insert("IWI", "a", "1", null, null, "WSAFE"), // the same cell again
            Insert("VENDOR_MASTER", "a", null, "v", "Air", "IS_ACTIVE"),
        })
            Assert.Throws<SqliteException>(() => Run(wrong));
    }

    [Fact]
    public void The_planners_keep_route_priorities_and_one_fed_in_hides_theirs()
    {
        RoutePriorities kept = new(File);
        kept.Set(null, null, "v", null, 2, "the hub's own", "planner");
        kept.Set(null, null, "v", null, 1, null, "planner"); // again: the new one
        kept.Set("a", "1", null, "Vessel", 3, null, "planner");
        Assert.Throws<ArgumentException>(() => kept.Set(null, null, null, null, 1, null, "planner"));
        Assert.Throws<ArgumentException>(() => kept.Set("a", null, null, null, 0, null, "planner"));

        List<RoutePriority> all = kept.All();
        Assert.Equal(["v 1 planner", "a 3 planner"], all.Select(p => $"{p.VendorCode ?? p.ITEMNUM} {p.Priority} {p.Why}"));
        RoutePriority fedIn = new(null, null, "v", null, 4, RoutePriorities.External);
        Assert.Equal(1, Assert.Single(RoutePriorities.Shadowed([fedIn, .. all])).Priority);
        Assert.True(kept.Unset("a", "1", null, "Vessel", "planner"));
        Assert.False(kept.Unset("a", "1", null, "Vessel", "planner"));
    }

    [Fact]
    public void A_file_of_decisions_alone_gains_the_scenarios_and_keeps_its_decisions()
    {
        using (SqliteConnection connection = new($"Data Source={File}"))
        {
            connection.Open();
            using SqliteCommand command = connection.CreateCommand();
            command.CommandText = OverridesFile.Migrations[0] + """
                ;INSERT INTO line_decision (plan_date, ITEMNUM, Warehouse, VendorCode, TransportMode, snapshot_id, recommended_qty, decided_qty, decided_by, decided_at)
                VALUES ('2025-07-18', 'a', '1', 'v', 'Vessel', 1, 10, 10, 'x', '2025-07-18 00:00:00.000');
                PRAGMA user_version = 1;
                """;
            command.ExecuteNonQuery();
        }

        ScenarioStore scenarios = new(File);
        scenarios.Create("after the upgrade", null, "planner");
        using DataFrame decided = new DecisionStore(File).Decisions(July18);
        Assert.Equal(1, decided.Height);
        Assert.Equal(42, DecisionStore.Version);
    }

    // ---------------------------------------------------------------- a scenario's branch of the lake

    /// <summary>A lake with demand types seeded, their log seeded empty (no snapshot), a plan published on the 11th, and a draft of that day.</summary>
    private PlanLake Planned()
    {
        PlanLake lake = new(Lake);
        using (DataFrame kinds = DataFrame.From<Kind>([new("a", "1", "Steady", 10), new("b", "1", "Lumpy", 3)]))
            lake.Seed(DemandTypeTable.Name, kinds);
        using (DataFrame log = DataFrame.From<Change>([]))
            lake.Seed(DemandTypeTable.Log, log, byDay: false);
        using (DataFrame orders = DataFrame.From<Order>([new("a", "1", "v", "Vessel", 10)]))
            lake.Write(MrpTable.Name, orders, July11);
        using (DataFrame drafted = DataFrame.From<Kind>([new("z", "1", "Draft", 1)]))
            new LakeStore(lake, new RawTables(), July11).Overwrite(DemandTypeTable.Name, drafted);
        return lake;
    }

    private static Dictionary<string, (long?, long?)> Refs(PlanLake lake) =>
        ScenarioLake.Tables.Where(lake.Has).ToDictionary(t => t, t => (lake.SnapshotOf(t, PlanLake.Main), lake.SnapshotOf(t, PlanLake.Draft)));

    private static string[] Kinds(LakeStore store)
    {
        using DataFrame read = store.Read(DemandTypeTable.Name);
        return [.. read.AsQueryable<Kind>().ToList().Select(k => $"{k.ITEMNUM} {k.DemandType}").Order()];
    }

    [Fact]
    public void A_scenario_runs_on_its_own_branch_from_main_and_leaves_main_and_the_draft_as_they_were()
    {
        PlanLake lake = Planned();
        var before = Refs(lake);
        Scenario s = new ScenarioStore(File).Create("branch", null, "planner");

        var (store, run) = ScenarioLake.Begin(lake, s, [], "planner");
        Assert.Equal(July11, run.BaseDay);
        Assert.Null(run.MainSnapshots[DemandTypeTable.Log]);
        // It reads what is published, never the draft.
        Assert.Equal(["a Steady", "b Lumpy"], Kinds(store));
        using (DataFrame incoming = DataFrame.From<Kind>([new("a", "1", "Lumpy", 12), new("c", "1", "Steady", 1)]))
        using (TableDelta delta = store.Update(DemandTypeTable.Name, incoming, Rules, new(2025, 7, 11, 8, 0, 0), "scenario", DemandTypeTable.Log))
            Assert.Equal((1L, 1L), (delta.New.Height, delta.Changed.Height));
        Assert.Equal(["a Lumpy", "b Lumpy", "c Steady"], Kinds(store));
        Assert.Throws<InvalidOperationException>(() => store.Publish());

        Assert.Equal(before, Refs(lake));
        Assert.NotNull(lake.SnapshotOf(DemandTypeTable.Log, s.Branch));
        using (LakeDiff diff = ScenarioLake.Diff(lake, s, PlanTables.Of(DemandTypeTable.Name)!, July11))
            Assert.Equal((2L, 3L, 1L, 1L, 0L), (diff.Published, diff.Drafted, diff.New.Height, diff.Changed.Height, diff.Removed.Height));
        Assert.Empty(ScenarioLake.Moved(lake, run));

        // Run again, it starts from main, not from the run before.
        var (again, _) = ScenarioLake.Begin(lake, s, [], "planner");
        Assert.Equal(["a Steady", "b Lumpy"], Kinds(again));
        Assert.Null(lake.SnapshotOf(DemandTypeTable.Log, s.Branch));

        Assert.Equal(1, ScenarioLake.Drop(lake, s) - 1); // demand types and the plan: the log had no branch left
        Assert.All(ScenarioLake.Tables.Where(lake.Has), t => Assert.Null(lake.SnapshotOf(t, s.Branch)));
        Assert.Equal(before, Refs(lake));
        Assert.Throws<ArgumentException>(() => new LakeStore(lake, new RawTables(), July11, PlanLake.Main));
    }

    [Fact]
    public void A_publish_after_the_run_shows_the_scenario_old_and_no_plan_published_is_refused()
    {
        Scenario s = new ScenarioStore(File).Create("old", null, "planner");
        PlanLake empty = new(Path.Combine(_root, "empty"));
        Assert.Contains("No plan has been published", Assert.Throws<InvalidOperationException>(() => ScenarioLake.Begin(empty, s, [], "planner")).Message);

        PlanLake lake = Planned();
        var (_, run) = ScenarioLake.Begin(lake, s, [], "planner");
        using (DataFrame orders = DataFrame.From<Order>([new("a", "1", "v", "Vessel", 12)]))
            lake.Write(MrpTable.Name, orders, July18);
        Assert.Equal([MrpTable.Name], ScenarioLake.Moved(lake, run));
    }

    [Fact]
    public void A_computed_scenario_is_published_main_moving_to_its_branch_and_is_then_kept_as_a_record()
    {
        PlanLake lake = Planned();
        ScenarioStore scenarios = new(File);
        Scenario s = scenarios.Create("published", null, "planner");
        Assert.Contains("has changed since the last run", Assert.Throws<InvalidOperationException>(() => scenarios.Publishable(s.Id)).Message);

        s = scenarios.Running(s.Id);
        var (store, run) = ScenarioLake.Begin(lake, s, [], "planner");
        using (DataFrame incoming = DataFrame.From<Kind>([new("a", "1", "Lumpy", 12), new("c", "1", "Steady", 1)]))
        using (store.Update(DemandTypeTable.Name, incoming, Rules, new(2025, 7, 11, 8, 0, 0), "scenario", DemandTypeTable.Log)) { }
        scenarios.Ran(s.Id, s.ChangedAt, run);
        var (ready, kept) = scenarios.Publishable(s.Id);

        // An unpublished draft exists unpublished: nothing moves.
        var before = Refs(lake);
        Assert.Contains("An unpublished draft exists", Assert.Throws<InvalidOperationException>(() => ScenarioLake.Publish(lake, ready, kept)).Message);
        Assert.Equal(before, Refs(lake));
        foreach (string table in ScenarioLake.Tables) lake.Discard(table);

        long? branch = lake.SnapshotOf(DemandTypeTable.Name, s.Branch);
        List<string> moved = ScenarioLake.Publish(lake, ready, kept);
        Assert.Equal([DemandTypeTable.Log, DemandTypeTable.Name], moved.Order());
        Assert.Equal((branch, branch, branch),
            (lake.SnapshotOf(DemandTypeTable.Name, PlanLake.Main), lake.SnapshotOf(DemandTypeTable.Name, PlanLake.Draft), lake.SnapshotOf(DemandTypeTable.Name, PlanLake.Tag(July11))));
        Assert.Equal(["a Lumpy", "b Lumpy", "c Steady"], Kinds(new LakeStore(lake, new RawTables(), July11)));

        scenarios.Published(s.Id, kept, moved.Count, "planner");
        Assert.Equal(ScenarioStore.PublishedState, scenarios.Find(s.Name)!.State);
        Assert.Contains("is published", Assert.Throws<InvalidOperationException>(() => scenarios.Running(s.Id)).Message);
        Assert.Contains("is published", Assert.Throws<InvalidOperationException>(() => scenarios.Discard(s.Id)).Message);
        Assert.Contains("is published", Assert.Throws<InvalidOperationException>(() => scenarios.Publishable(s.Id)).Message);
        // Its cells are frozen in the file itself, and the publish is never undone.
        using SqliteConnection connection = new($"Data Source={File}");
        connection.Open();
        foreach (string sql in new[]
        {
            $"INSERT INTO scenario_overlay (scenario_id, table_name, ITEMNUM, Warehouse, column_name, value, set_by, set_at) VALUES ({s.Id}, 'IWI', 'a', '1', 'MOQ', '5', 'x', 'now')",
            $"DELETE FROM scenario_publish WHERE scenario_id = {s.Id}",
        })
        {
            using SqliteCommand command = connection.CreateCommand();
            command.CommandText = sql;
            Assert.Throws<SqliteException>(() => command.ExecuteNonQuery());
        }
    }

    [Fact]
    public void A_scenario_is_not_published_over_a_plan_published_after_it_ran()
    {
        PlanLake lake = Planned();
        foreach (string table in ScenarioLake.Tables) lake.Discard(table);
        ScenarioStore scenarios = new(File);
        Scenario s = scenarios.Running(scenarios.Create("overtaken", null, "planner").Id);
        var (_, run) = ScenarioLake.Begin(lake, s, [], "planner");
        scenarios.Ran(s.Id, s.ChangedAt, run);
        using (DataFrame orders = DataFrame.From<Order>([new("a", "1", "v", "Vessel", 12)]))
            lake.Write(MrpTable.Name, orders, July18);
        lake.Publish(MrpTable.Name, July18);

        var (ready, kept) = scenarios.Publishable(s.Id);
        Assert.Contains("Run the scenario again", Assert.Throws<InvalidOperationException>(() => ScenarioLake.Publish(lake, ready, kept)).Message);
    }

    /// <summary>A scenario published in the file (its run as of the 11th), its cells set against <see cref="Master"/>.</summary>
    private long PublishedWith(params ScenarioOverlay[] cells)
    {
        ScenarioStore scenarios = new(File);
        Scenario s = scenarios.Create($"published {Guid.NewGuid():N}", null, "planner");
        using (RawTables master = Master()) scenarios.Set(s.Id, cells, master, "planner");
        scenarios.Published(s.Id, new(July11, new Dictionary<string, long?>(), "planner", DateTime.UtcNow), 0, "planner");
        return s.Id;
    }

    [Fact]
    public void A_published_scenarios_master_data_cells_become_change_requests_with_the_erps_value_and_its_transport_days_do_not()
    {
        long id = PublishedWith(
            Iwi("a", "1", "MOQ", "6"), Iwi("b", "1", "WSAFE", "20") with { Note = "project" }, new("IIM", "a", null, null, null, "NETWEIGHT_KG", "1.5"),
            new("VENDOR_MASTER", null, null, "v", "Vessel", "TransportLeadTimeDays", "40", "port strike"), new("VENDOR_MASTER", null, null, "v", "Air", "IS_ACTIVE", "N"));
        ChangeRequests requests = new(File);
        using RawTables master = Master();

        List<ChangeRequest> raised = requests.Raise(id, [.. new ScenarioStore(File).Overlays(id).Select(o => o.Overlay)], master, "planner");

        // The weight is the ERP's already: raised applied. b's safety stock is not set in the ERP. The transport days are no request.
        Assert.Equal(["IWI[a, 1].MOQ 5 -> 6 pending", "IWI[b, 1].WSAFE  -> 20 pending", "VENDOR_MASTER[v, Air].IS_ACTIVE Y -> N pending", "IIM[a].NETWEIGHT_KG 1.5 -> 1.5 applied"],
            raised.Select(r => $"{r.Cell.Cell} {r.Before} -> {r.Requested} {r.State}"));
        Assert.Equal([("published", 3)], requests.PendingByScenario().Select(p => (p.Scenario[..9], p.Count)));
        using DataFrame frame = ChangeRequests.Frame(raised);
        Assert.Equal(["Id", "Scenario", "Table", "ITEMNUM", "Warehouse", "VendorCode", "TransportMode", "Column", "Before", "Requested", "State", "RaisedAt", "ResolvedAt", "Found", "Note"],
            frame.Columns);
    }

    [Fact]
    public void An_import_settles_the_requests_the_erp_took_or_overrode_and_a_planner_withdraws_one_saying_why()
    {
        long id = PublishedWith(Iwi("a", "1", "MOQ", "6"), Iwi("a", "2", "MOQ", "8"), Iwi("b", "1", "WLOTS", "3"));
        ChangeRequests requests = new(File);
        using (RawTables master = Master()) requests.Raise(id, [.. new ScenarioStore(File).Overlays(id).Select(o => o.Overlay)], master, "planner");

        // The ERP took a's MOQ in warehouse 1, set 4 in warehouse 2; b's lot size it left as it was.
        using RawTables after = new(
            ("IWI", DataFrame.From<WarehouseOrdering>([new("a", "1", 30, 2, 6, 1), new("b", "1", 20, null, 1, 1), new("a", "2", 40, 0, 4, 1)])));
        Assert.Equal((1, 1), requests.Reconcile(after, "import"));
        Assert.Equal((0, 0), requests.Reconcile(after, "import"));
        Assert.Equal(["IWI[a, 1].MOQ applied ", "IWI[a, 2].MOQ superseded 4", "IWI[b, 1].WLOTS pending "],
            requests.List(id).Select(r => $"{r.Cell.Cell} {r.State} {r.Found}"));

        long pending = requests.List(id, ChangeRequests.Pending).Single().Id;
        Assert.Throws<ArgumentException>(() => requests.Withdraw(pending, "planner", " "));
        requests.Withdraw(pending, "planner", "the vendor keeps its lots");
        Assert.Throws<InvalidOperationException>(() => requests.Withdraw(pending, "planner", "again"));
        Assert.Empty(requests.PendingByScenario());

        // A request is a record: resolved, it is kept as it was, and never deleted.
        using SqliteConnection connection = new($"Data Source={File}");
        connection.Open();
        foreach (string sql in new[] { $"UPDATE change_request SET state = 'pending', resolved_at = NULL WHERE id = {pending}", "DELETE FROM change_request" })
        {
            using SqliteCommand command = connection.CreateCommand();
            command.CommandText = sql;
            Assert.Throws<SqliteException>(() => command.ExecuteNonQuery());
        }
    }

    [Fact]
    public void A_published_scenarios_transport_days_come_before_the_measured_for_their_validity_and_then_no_longer()
    {
        ScenarioOverlay vessel = new("VENDOR_MASTER", null, null, "v", "Vessel", "TransportLeadTimeDays", "40", "port strike");
        long first = PublishedWith(vessel, Iwi("a", "1", "MOQ", "6"));
        ProductionOverrides overrides = new(File);

        ProductionOverride made = Assert.Single(overrides.Make(first, [.. new ScenarioStore(File).Overlays(first).Select(o => o.Overlay)], July11, 30, "planner"));
        Assert.Equal((July11, July11.AddDays(29)), (made.From, made.Until)); // the MOQ is a change request, not an override
        Assert.Empty(overrides.ValidOn(July11.AddDays(-1)));
        Assert.Empty(overrides.ValidOn(July11.AddDays(30)));
        ScenarioOverlay taken = Assert.Single(overrides.ValidOn(July18));
        Assert.Equal(("40", $"scenario '{made.Scenario}' until 2025-08-09: port strike"), (taken.Value, taken.Note));
        Assert.Empty(overrides.Ending(July18));
        Assert.Single(overrides.Ending(new(2025, 8, 2)));

        // A newer scenario's value of the same cell comes first; ended early, the older is back.
        long second = PublishedWith(vessel with { Value = "35", Note = "strike easing" });
        ProductionOverride newer = Assert.Single(overrides.Make(second, [.. new ScenarioStore(File).Overlays(second).Select(o => o.Overlay)], July18, 10, "planner"));
        Assert.Equal("35", Assert.Single(overrides.ValidOn(new(2025, 7, 20))).Value);
        Assert.Throws<ArgumentException>(() => overrides.End(newer.Id, new(2025, 7, 20), "planner", ""));
        overrides.End(newer.Id, new(2025, 7, 20), "planner", "the strike ended");
        Assert.Equal("35", Assert.Single(overrides.ValidOn(new(2025, 7, 19))).Value);
        Assert.Equal("40", Assert.Single(overrides.ValidOn(new(2025, 7, 20))).Value);
        Assert.Throws<InvalidOperationException>(() => overrides.End(newer.Id, new(2025, 7, 21), "planner", "again"));

        // A run takes them (on the 18th the newer: it ends the 20th) as transport days before the measured; a scenario's own cell comes first.
        using RawTables master = Master();
        LakeStore production = new(Planned(), master, July18) { Standing = overrides.ValidOn(July18) };
        using (Sources source = new(production))
            Assert.Equal([("v", "Vessel", 35L)], source.TransportOverrides().ToList().Select(t => (t.VendorCode, t.TransportMode, t.TransportLeadTimeDays)));
        LakeStore scenario = new(new PlanLake(Lake), new ScenarioWarehouse(master, [vessel with { Value = "50" }], "own"), July18, "scenario-9")
        {
            Standing = overrides.ValidOn(July18),
        };
        Assert.Equal(["50 scenario 'own': port strike"], scenario.Overrides.Select(o => $"{o.Value} {o.Note}"));
    }

    [Fact]
    public void A_scenarios_route_priorities_come_first_in_its_run_and_once_published_in_production_for_a_while()
    {
        ScenarioStore scenarios = new(File);
        Scenario s = scenarios.Create("ranked", null, "planner");
        s = scenarios.Running(s.Id);
        scenarios.Ran(s.Id, s.ChangedAt, new(July11, new Dictionary<string, long?>(), "planner", DateTime.UtcNow));
        Assert.Throws<ArgumentException>(() => scenarios.SetPriority(s.Id, null, null, null, null, 1, null, "planner"));
        Assert.Throws<ArgumentException>(() => scenarios.SetPriority(s.Id, null, null, "v", null, 0, null, "planner"));
        scenarios.SetPriority(s.Id, null, null, "v", "Air", 1, "air first", "planner");
        scenarios.SetPriority(s.Id, "a", null, null, null, 2, null, "planner");
        Assert.Equal(ScenarioStore.Draft, scenarios.Find(s.Name)!.State); // an edit after the run
        Assert.True(scenarios.UnsetPriority(s.Id, "a", null, null, null));
        Assert.False(scenarios.UnsetPriority(s.Id, "a", null, null, null));
        RoutePriority own = Assert.Single(scenarios.Priorities(s.Id));
        Assert.Equal((RoutePriorities.Manual, "scenario 'ranked': air first"), (own.Source, own.Why));

        scenarios.Published(s.Id, new(July11, new Dictionary<string, long?>(), "planner", DateTime.UtcNow), 0, "planner");
        Assert.Contains("is published", Assert.Throws<InvalidOperationException>(() => scenarios.SetPriority(s.Id, null, null, "w", null, 1, null, "planner")).Message);
        ProductionOverrides overrides = new(File);
        ProductionPriority made = Assert.Single(overrides.MakePriorities(s.Id, scenarios.Priorities(s.Id), July11, 30, "planner"));
        Assert.Equal("scenario 'ranked' until 2025-08-09: air first", made.Priority.Why);
        Assert.Empty(overrides.PrioritiesOn(new(2025, 8, 10)));
        Assert.Single(overrides.PrioritiesOn(July18));

        // A scenario run: its own priorities, then production's for the matches it does not set; production: the valid ones.
        PlanLake lake = Planned();
        Scenario other = scenarios.Create("other", null, "planner");
        var (run, _) = ScenarioLake.Begin(lake, other, [], "planner", priorities: [new(null, null, "v", "Air", 4, RoutePriorities.Manual, "own")],
            produced: overrides.PrioritiesOn);
        Assert.Equal(["4 own"], run.Manual.Select(p => $"{p.Priority} {p.Why}"));
        var (bare, _) = ScenarioLake.Begin(lake, other, [], "planner", produced: overrides.PrioritiesOn);
        Assert.Equal([1L], bare.Manual.Select(p => p.Priority));

        overrides.EndPriority(made.Id, July18, "planner", "air is back to normal");
        Assert.Empty(overrides.PrioritiesOn(July18));
        Assert.Throws<InvalidOperationException>(() => overrides.EndPriority(made.Id, July18, "planner", "again"));
    }

    [Theory]
    [InlineData("6", "6.0", true)]
    [InlineData("1.5", "1.50", true)]
    [InlineData(" Y", "Y", true)]
    [InlineData("N", "Y", false)]
    [InlineData(null, null, true)]
    [InlineData(null, "0", false)]
    public void Values_are_the_same_as_numbers_where_both_are(string? a, string? b, bool same) => Assert.Equal(same, ChangeRequests.Same(a, b));

    // ---------------------------------------------------------------- on the real warehouse

    /// <summary>
    /// MRP published as of the 18th on a lake fresh from the warehouse; then the same MRP for a scenario without cells
    /// (the same lines) and for one that raises an ordered item's MOQ (only that item's lines change).
    /// </summary>
    [WarehouseFact]
    public void An_empty_scenario_plans_as_main_and_one_cell_moves_only_what_hangs_on_it()
    {
        PlanLake lake = Warehouse.InLake(Lake);
        LakeStore main = Warehouse.Store(lake, July18);
        MrpTable.Update(main, July18);
        InventoryPlan.Update(main, July18, new(), new());
        foreach (string table in ScenarioLake.Tables.Where(lake.Has)) lake.Publish(table, July18);
        var before = Refs(lake);
        ScenarioStore store = new(File);
        PlanTable mrp = PlanTables.Of(MrpTable.Name)!;

        Scenario empty = store.Create("nothing", null, "planner");
        var (same, _) = ScenarioLake.Begin(lake, empty, [], "planner");
        MrpTable.Update(same, July18);
        using (LakeDiff diff = ScenarioLake.Diff(lake, empty, mrp, July18))
        {
            Assert.True(diff.Published > 0);
            Assert.Equal((diff.Published, 0L, 0L, 0L), (diff.Drafted, diff.New.Height, diff.Changed.Height, diff.Removed.Height));
        }

        // An item ordered by sea, its MOQ raised far above what is ordered.
        using DataFrame published = lake.ReadDay(MrpTable.Name, July18, PlanLake.Main);
        Order line = published.Select("ITEMNUM", "Warehouse", "VendorCode", "TransportMode", "OrderQty").AsQueryable<Order>()
            .Where(o => o.TransportMode == "Vessel").OrderBy(o => o.ITEMNUM).First();
        Scenario moq = store.Create("moq up", null, "planner");
        store.Set(moq.Id, [Iwi(line.ITEMNUM, line.Warehouse, "MOQ", $"{line.OrderQty + 1000}")], new LakeWarehouse(lake), "planner");
        DateTime begun = store.Running(moq.Id).ChangedAt;
        var (raised, run) = ScenarioLake.Begin(lake, moq, [.. store.Overlays(moq.Id).Select(o => o.Overlay)], "planner");
        MrpTable.Update(raised, July18);
        InventoryPlan.Update(raised, July18, new(), new());
        store.Ran(moq.Id, begun, run);

        using (LakeDiff diff = ScenarioLake.Diff(lake, moq, mrp, July18))
        {
            Assert.Equal((0L, 0L), (diff.New.Height, diff.Removed.Height));
            Assert.InRange(diff.Changed.Height, 1, 2); // its sea line, and its bridge where it flies some
            Assert.All(diff.Changed.AsQueryable<Order>().ToList(), o => Assert.Equal((line.ITEMNUM, line.Warehouse), (o.ITEMNUM, o.Warehouse)));
            Assert.Contains(diff.Changed.AsQueryable<Order>().ToList(), o => o.OrderQty >= line.OrderQty + 1000);
        }
        Assert.Equal(before, Refs(lake));
        Assert.Equal(ScenarioStore.Computed, store.Find(moq.Name)!.State);

        LakeWarehouse warehouse = new(lake);
        List<KpiComparison> kpis = ScenarioKpis.Compare(
            ScenarioKpis.Of(lake, July18, PlanLake.Main, warehouse),
            ScenarioKpis.Of(lake, July18, moq.Branch, warehouse));
        KpiComparison all = kpis.Single(k => k.Kpi == ScenarioKpis.OrderValue && k.Part == ScenarioKpis.All);
        Assert.True(all.Scenario > all.Main);
        // Its sea line arrives within the eight weeks; the safety stock hangs not on the MOQ.
        Assert.True(kpis.Single(k => k.Kpi == ScenarioKpis.ProjectedValue && k.Part.StartsWith("week 8", StringComparison.Ordinal)) is { } week8 && week8.Scenario > week8.Main);
        KpiComparison safety = kpis.Single(k => k.Kpi == ScenarioKpis.SafetyValue);
        Assert.True(safety.Main > 0);
        Assert.Equal(safety.Main, safety.Scenario, 1e-6); // sums in no particular order differ in the last bits
    }
}
