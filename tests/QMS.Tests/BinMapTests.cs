using Bunit;
using Microsoft.Data.Sqlite;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Bins;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Planning;
using QMS.Core.Storage;
using QMS.Web.Components.Pages;

namespace QMS.Tests;

/// <summary>The warehouse by its bins: stock, picks and what is ordered together.</summary>
public sealed class BinMapTests : IDisposable
{
    private sealed record Location(string Warehouse, string WLOC, double X, double Y, double Z, string? WLTYP = null);

    private sealed record Held(string Warehouse, string LOCATION, string ITEMNUM, string? ITEMDESC, double? QTYOH, double? STOCKVAL);

    private sealed record Home(string ITEMNUM, string Warehouse, string? WLOC);

    private sealed record Master(string ITEMNUM, string? IDESC, string? IVEND, string? VNDNAM, string? CXPPLC, double? NETWEIGHT_KG = null, string? PGC = null, double? ISCST = null);

    private sealed record Coming(string ITEMNUM, string Warehouse, double? RemainingQty);

    private sealed record Line(
        string LORD, string LLINE, string ITEMNUM, string Warehouse, DateOnly LODTE, DateOnly? LRDTE, double LQORD, string? SBSWKT, long IS_CHANGED, DateOnly? CHANGE_DATE);

    private static readonly DateOnly Friday = new(2025, 7, 18);

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"qms-bins-{Guid.NewGuid():N}");

    public BinMapTests() => Directory.CreateDirectory(_root);

    public void Dispose()
    {
        SqliteConnection.ClearAllPools();
        Directory.Delete(_root, recursive: true);
    }

    /// <summary>
    /// a and b on six orders together, 13 m apart (5 and 12); b up at 2.4 m; c alone, twice, its home bin unknown; a kit's receipt, an
    /// order of a year and a half ago and one after the day count for nothing. Bins D1 and D2 are one place.
    /// </summary>
    private static (string Name, DataFrame Rows)[] Tables()
    {
        static Line Of(string order, string item, DateOnly day, double quantity = 1, string? type = null) => new(order, item, item, "5", day, day, quantity, type, 0, null);
        Line[] lines =
        [
            .. Enumerable.Range(1, 6).SelectMany(i => new[] { Of($"o{i}", "a", Friday.AddDays(-i)), Of($"o{i}", "b", Friday.AddDays(-i)) }), Of("s1", "a", Friday), Of("s2", "c", Friday), Of("s3", "c", Friday),
            Of("k", "c", Friday, -1, "ASX"), Of("old", "c", Friday.AddMonths(-18)), Of("next", "c", Friday.AddDays(1)),
        ];
        return
        [
            ("ILM", DataFrame.From<Location>([new("5", "A1", 1, 1, 0.5), new("5", "B1", 6, 13, 2.4), new("5", "D1", 3, 3, 1), new("5", "D2", 3, 3, 1)])),
            ("STKOH", DataFrame.From<Held>([new("5", "A1", "a", "SEAL", 5, 500_000), new("5", "D2", "c", "BOLT", 2, 20), new("5", "D1", "b", "NUT", 0, 0), new("5", "ELSEWHERE", "a", "SEAL", 9, 9), new("6", "A1", "a", "SEAL", 9, 9)])),
            ("IWI", DataFrame.From<Home>([new("a", "5", "A1"), new("b", "5", "B1"), new("c", "5", "ELSEWHERE"), new("a", "6", "B1")])),
            ("IIM", DataFrame.From<Master>([new("a", "SEAL", null, null, "P"), new("b", "NUT", null, null, "Q", 0.5), new("c", "BOLT", null, null, null), new("d", "NUT", null, null, "Q", 0.6)])),
            ("PO_INTRANSIT_RAW", DataFrame.From<Coming>([new("d", "5", 4), new("d", "5", 3), new("d", "6", 9), new("a", "5", 1)])),
            ("DEMANDHISTORY_RAW", DataFrame.From<Line>(lines)),
        ];
    }

    [Fact]
    public void A_warehouse_shows_its_stock_its_picks_and_what_is_ordered_together()
    {
        using RawTables raw = new(Tables());
        Assert.Equal(["5"], BinMap.Warehouses(raw));
        BinMap map = BinMap.Of(raw, "5", Friday);
        Assert.Equal(["A1", "B1", "D1", "D2"], map.Bins.Select(b => b.WLOC));
        Assert.Equal([new BinStock("A1", "a", "SEAL", 5, 500_000, "P"), new BinStock("D2", "c", "BOLT", 2, 20)], map.Stock);
        // 15 picks: a makes 7 and b 6, the first 80 in 100; c the rest.
        Assert.Equal([new PickedItem("a", "SEAL", "A1", 7, "A", 0, "P"), new PickedItem("b", "NUT", "B1", 6, "A", 0, "Q"), new PickedItem("c", "BOLT", null, 2, "B", null)], map.Items);
        Assert.Equal([new ItemPair("a", "b", 6, 13)], map.Pairs);
        Assert.Equal([new HomedItem("a", "SEAL", "A1", null, 5, 7, "P"), new HomedItem("b", "NUT", "B1", 0.5, 0, 6, "Q")], map.Homes); // c has no home on the map
        Assert.Equal(15, map.Orders.Count);
        Assert.Equal([new PlacelessItem("d", "NUT", 0.6, "Q", null, 0, 7, 0)], map.Placeless);
        Assert.Equal(1, map.OffTheMap); // c: ELSEWHERE is a bin, but not on the map
        // Unless it is said to be none: c, 2 pieces in the warehouse, is without a place; on the floor, it says so.
        foreach (string meaning in new[] { BinCodes.None, BinCodes.Floor })
        {
            BinMap marked = BinMap.Of(raw, "5", Friday, [new("5", "ELSEWHERE", meaning, "planner", DateTime.UnixEpoch), new("6", "A1", BinCodes.None, "planner", DateTime.UnixEpoch)]);
            Assert.Equal((0, 2), (marked.OffTheMap, marked.Placeless.Count));
            Assert.Equal(new PlacelessItem("c", "BOLT", null, null, null, 2, 0, 2, meaning == BinCodes.Floor ? "ELSEWHERE" : null), marked.Placeless[0]);
        }
    }

    [Fact]
    public void What_a_bin_code_stands_for_is_said_changed_and_taken_back()
    {
        BinCodes codes = new(Path.Combine(_root, "overrides.db"));
        codes.Mark("5", ["X", " Y ", "X"], BinCodes.None, "planner");
        codes.Mark("5", ["Y"], BinCodes.Floor, "planner");
        Assert.Equal(["5 X none", "5 Y floor"], codes.Now().Select(c => $"{c.Warehouse} {c.Code} {c.Meaning}"));
        codes.Mark("5", ["X", "Z"], null, "planner");
        Assert.Equal(["Y"], codes.Now().Select(c => c.Code));
        Assert.Throws<ArgumentException>(() => codes.Mark("5", ["X"], "attic", "planner"));
        using SqliteConnection connection = new OverridesFile(Path.Combine(_root, "overrides.db")).Open();
        Assert.Contains("not deleted", Assert.Throws<SqliteException>(() => OverridesFile.Execute(connection, "DELETE FROM bin_code")).Message);
    }

    [Fact]
    public void Its_queries_run_in_the_engine()
    {
        using DataFrame orders = DataFrame.From<BinMap.OnOrder>([new("1", "a"), new("1", "b")]);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", BinMap.Pairings(orders.AsQueryable<BinMap.OnOrder>()).Explain());
        using DataFrame lines = DataFrame.From<OrderLine>([new("a", "5", Friday, Friday, 1, "1", "1")]), home = DataFrame.From<HomeBin>([]), names = DataFrame.From<ItemDescription>([]);
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]",
            BinMap.Picked(lines.AsQueryable<OrderLine>(), home.AsQueryable<HomeBin>(), names.AsQueryable<ItemDescription>()).Explain());
    }

    [Fact]
    public void Communities_are_the_nodes_more_tied_to_each_other_than_to_the_rest()
    {
        // Two rings of four and one of three, each tied to the next by one weak edge.
        static IEnumerable<(string, string, double)> Ring(string name, int n) => from i in Enumerable.Range(0, n) from j in Enumerable.Range(i + 1, n - i - 1) select ($"{name}{i}", $"{name}{j}", 5.0);
        List<(string, string, double)> edges = [.. Ring("z", 4), .. Ring("a", 4), .. Ring("m", 3), ("z0", "a0", 1), ("a1", "m0", 1)];
        Dictionary<string, int> found = Communities.Of(edges);
        Assert.Equal(["a0 a1 a2 a3", "z0 z1 z2 z3", "m0 m1 m2"], found.GroupBy(x => x.Value).OrderBy(g => g.Key).Select(g => string.Join(" ", g.Select(x => x.Key).Order())));
        Assert.Equal(found, Communities.Of(edges.AsEnumerable().Reverse().Select(e => (e.Item2, e.Item1, e.Item3))));
        Assert.Empty(Communities.Of([]));
    }

    [Fact]
    public void The_page_goes_along_the_plans_weeks()
    {
        using BunitContext page = new();
        Someone.AtDesk(page.Services, Path.Combine(_root, "lake"), Path.Combine(_root, "overrides.db"));
        page.JSInterop.Mode = JSRuntimeMode.Loose;
        page.JSInterop.SetupModule(_ => true).Mode = JSRuntimeMode.Loose;
        PlanLake lake = new(Path.Combine(_root, "lake"));
        foreach (var (name, rows) in Tables())
            using (rows) lake.Seed(name, rows, byDay: false);
        void Plan<T>(string name, params T[] rows)
        {
            using DataFrame frame = DataFrame.From<T>(rows);
            lake.Write(name, frame, Friday);
        }
        using (DataFrame stock = DataFrame.From<OnHand>([new("a", "5", 5, 4), new("c", "5", 2, 2)])) lake.Seed("STKOH_IWI_AVAIL", stock, byDay: false);
        // b comes as proposed, more than its bin holds; a is wanted more than there is.
        Plan(MrpTable.Name, new SmartOrder("b", "5", "v", "Courier", "Main", 1000, 7, new(2025, 7, 25), null, "Y", null, null, "", "", 0, 0, 0, 0, 0, 1, null, null, Friday));
        Plan(InventoryPlan.Name, new InventoryMove("a", "5", new(2025, 7, 21), new(2025, 7, 27), InventoryPlan.Demand, -9));
        Plan(Pegging.Name, new Peg("a", "5", Pegging.Forecast, "W01", new(2025, 7, 21), "", "", "", null, 9, null));
        using (DataFrame came = DataFrame.From<QMS.Core.LeadTime.Delivery>([new("po", "1", "v", "5", "a", Friday, Friday, null, null, "Air", 2)])) lake.Seed("PO_DELIVERY_HISTORY_RAW", came, byDay: false);
        Plan(QMS.Core.Fcl.Cargo.Name, new QMS.Core.Fcl.ItemVolume("a", 1, 1, "IIM", Friday), new QMS.Core.Fcl.ItemVolume("b", 10, 10, "IIM", Friday));
        using (DataFrame calendar = PlanCalendar.Of(Friday, 2)) lake.Write(PlanCalendar.Name, calendar, Friday);

        IRenderedComponent<PlanBins> shown = page.Render<PlanBins>();
        shown.WaitForElement("canvas");
        shown.FindAll("button").Single(b => b.TextContent == "Weekly projection").Click();
        shown.WaitForAssertion(() => Assert.Contains("Today, 2025-07-18", shown.Find("output").TextContent));
        Assert.Contains("B1", shown.Find("aside").TextContent); // too full later
        shown.Find("input[type=range]").Input("18");
        shown.WaitForAssertion(() => Assert.Equal("As of 2025-07-27", shown.Find("output").TextContent));
        Assert.Contains("Incoming: 1 items", shown.Markup);
        Assert.Contains("Outgoing: 1 items", shown.Markup);
        Assert.Contains("Stockouts: 1 items", shown.Markup);
        Assert.Contains("1,000", shown.FindAll("aside table")[0].TextContent);
        shown.Find("input[type=checkbox]").Change(false);
        shown.WaitForAssertion(() => Assert.Contains("None. All incoming stock fits", shown.Markup));
        Assert.Contains("Incoming: 0 items", shown.Markup);
        shown.Find("input[type=range]").Input("3");
        shown.WaitForAssertion(() => Assert.Contains("No stock ledger is available", shown.Markup));
        shown.Find(".weeks select").Change("moves");
        Assert.Contains("No movement", shown.Find(".scale").TextContent);
        shown.FindAll(".bar")[18].Click();
        shown.WaitForAssertion(() => Assert.Equal("As of 2025-07-27", shown.Find("output").TextContent));
        shown.FindAll("button").Single(b => b.TextContent == "Play").Click();
        shown.WaitForAssertion(() => Assert.Contains("As of 2025-07-31", shown.Find("output").TextContent), TimeSpan.FromSeconds(5));
    }

    [Fact]
    public void The_page_lights_what_is_asked_for_and_leaves_out_the_inactive()
    {
        string planners = Path.Combine(_root, "overrides.db");
        using BunitContext page = new();
        Someone.AtDesk(page.Services, Path.Combine(_root, "lake"), planners);
        page.JSInterop.Mode = JSRuntimeMode.Loose;
        BunitJSModuleInterop script = page.JSInterop.SetupModule(_ => true);
        script.Mode = JSRuntimeMode.Loose;
        PlanLake lake = new(Path.Combine(_root, "lake"));
        foreach (var (name, rows) in Tables())
            using (rows)
            {
                lake.Seed(name, rows, byDay: false);
                if (name == "IIM") lake.Write(MrpTable.Name, rows, Friday); // gives the days there are
            }
        new InactiveItems(planners).Set(["c"], null, "direct", "planner");

        IRenderedComponent<PlanBins> shown = page.Render<PlanBins>();
        shown.WaitForElement("canvas");
        Assert.Contains("4 bins in 3 locations", shown.Markup);
        Assert.Contains("3 bins are empty", shown.Markup); // what D2 holds is not planned

        shown.FindAll("button").Single(b => b.TextContent == "Picks").Click();
        shown.WaitForAssertion(() => Assert.Contains("Frequent forklift picks", shown.Markup));
        Assert.Contains("2.4 m", shown.FindAll("table")[0].TextContent);
        shown.FindAll("button").Single(b => b.TextContent == "Utilization").Click();
        shown.WaitForAssertion(() => Assert.Contains("Run the plan again to view bin utilization", shown.Markup)); // this plan kept no volumes
        shown.FindAll("button").Single(b => b.TextContent == "Weekly projection").Click();
        shown.WaitForAssertion(() => Assert.Contains("no inventory projection or pegging data", shown.Markup));
        shown.FindAll("button").Single(b => b.TextContent == "Business lines").Click();
        shown.WaitForAssertion(() => Assert.Contains("2 business lines", shown.Markup));
        Assert.Equal(["P 1 1 500,000 7", "Q 0 0 0 6"], shown.FindAll("aside tbody tr").Select(r => string.Join(" ", r.Children.Select(c => c.TextContent.Trim()))));
        shown.FindAll("aside button.item")[0].Click();
        shown.WaitForAssertion(() => Assert.Equal("P: 1 location", shown.Find("[role=status]").TextContent));
        shown.FindAll("button").Single(b => b.TextContent == "Ordered together").Click();
        shown.WaitForAssertion(() => Assert.Contains("1 item groups ordered together", shown.Markup));
        shown.FindAll("button.item").First(b => b.TextContent.StartsWith("a, b")).Click();
        shown.WaitForAssertion(() => Assert.Contains("a in A1, b in B1: 13.0 m apart", shown.Markup));

        shown.FindAll("button").Single(b => b.TextContent == "Relocation").Click();
        shown.WaitForAssertion(() => Assert.Contains("1 items of 10 kg or less are stored above floor level, causing 6 forklift picks per year", shown.Markup));
        Assert.Contains("1 items have no available location at floor level", shown.Markup); // the only rack here is its own
        Assert.Contains("No picking point is defined", shown.Markup);

        shown.FindAll("button").Single(b => b.TextContent == "Unassigned items").Click();
        shown.WaitForAssertion(() => Assert.Contains("1 unassigned items", shown.Markup));
        shown.WaitForAssertion(() => Assert.Contains("Suggested locations", shown.Markup));
        shown.Find("input[placeholder='Item number']").Change("a");
        shown.Find("form").Submit();
        shown.WaitForAssertion(() => Assert.Contains("Most similar items: b in B1", shown.Markup));
        shown.Find("input[placeholder='Item number']").Change("zz");
        shown.Find("form").Submit();
        shown.WaitForAssertion(() => Assert.Contains("Item zz does not exist", shown.Markup));

        shown.Find("input[type=search]").Change("seal");
        shown.WaitForAssertion(() => Assert.Contains("SEAL", shown.Find("aside").TextContent)); // one place: opened
        shown.Find("input[type=search]").Change("nothing such");
        shown.WaitForAssertion(() => Assert.Contains("No results for nothing such.", shown.Markup));
    }
}
