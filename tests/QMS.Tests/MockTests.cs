using System.Diagnostics;
using Bunit;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Bins;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.Decisions;
using QMS.Core.Fcl;
using QMS.Core.Network;
using QMS.Core.Runs;
using QMS.Core.Storage;
using QMS.Mock;
using QMS.Web;
using QMS.Web.Components.Pages;

namespace QMS.Tests;

/// <summary>The invented business: planned from nothing, consistent with itself, with something of everything, and nobody's.</summary>
public sealed class MockTests(MockEnvironment mock) : IClassFixture<MockEnvironment>
{
    private static readonly DateOnly Day = MockSettings.Default.AsOf;

    private sealed record Movement(DateOnly TRANS_DATE, string Warehouse, string ITEMNUM, double QTY, double BALANCE);

    private PlanLake Lake => new(Path.Combine(mock.Root, "lake"));

    private List<T> Rows<T>(string table)
    {
        using DataFrame rows = Lake.ReadDay(table, Day, PlanLake.Main);
        return rows.AsQueryable<T>().ToList();
    }

    [Fact]
    public void A_lake_with_nothing_but_the_erps_tables_is_planned_and_has_something_of_everything()
    {
        Assert.True(mock.ExitCode == 0, mock.Output);
        string[] Kinds<T>(string table, Func<T, string> kind) => [.. Rows<T>(table).Select(kind).Distinct()];
        Assert.Empty(new[] { "Intermittent Demand", "Single Demand", "New Item", "Replaced", "Steady Demand", "Seasonal Demand", "Trended Demand" }.Except(Kinds<DemandClass>(DemandTypeTable.Name, d => d.DemandType)));
        Assert.Empty(new[] { PlanExceptions.Late, PlanExceptions.Unsourced, PlanExceptions.OverConsumed, PlanExceptions.OrderLate }.Except(Kinds<PlanException>(PlanExceptions.Name, e => e.Symptom)));
        Assert.Empty(new[] { PlanExceptions.NoActiveSource, PlanExceptions.RouteNotAllowed, PlanExceptions.NoRoute, PlanExceptions.SupplyLate }.Except(Kinds<ExceptionCause>(PlanExceptions.Causes, c => c.CauseCode)));
        Assert.Empty(new[] { SmartMrp.Sea, SmartMrp.Bridge, SmartMrp.Main }.Except(Kinds<SmartOrder>(MrpTable.Name, o => o.Plan)));
        Assert.Empty(new[] { Etas.Confirmed, Etas.Shipped, Etas.Single }.Except(Kinds<EtaRow>(EtaTable.Name, e => e.ETA_Flag)));
        Assert.NotEmpty(Rows<ConsolidationLine>(Consolidation.Name));
        Assert.NotEmpty(Rows<BlockedFlight>(Flights.Name));
    }

    private void AddDesk(IServiceCollection services) => Someone.AtDesk(services, Path.Combine(mock.Root, "lake"), Path.Combine(mock.Root, "overrides.db"));

    private (BinMap Map, StockWeeks Weeks) Warehouse(string warehouse)
    {
        ServiceCollection services = new();
        AddDesk(services);
        using ServiceProvider provider = services.BuildServiceProvider();
        BinDesk desk = provider.GetRequiredService<BinDesk>();
        BinMap map = desk.Map(warehouse);
        return (map, desk.Weeks(map, true)!);
    }

    private Sources Read() => new(new LakeStore(Lake, new LakeWarehouse(Lake), Day));

    [Fact]
    public void What_the_branch_is_sent_is_what_the_main_warehouse_plans_to_send()
    {
        List<PlannedTransfer> transfers = Rows<PlannedTransfer>(Transfers.Name);
        Assert.NotEmpty(transfers);
        Assert.All(transfers, t => Assert.Equal("3", t.ToWarehouse));
        Assert.Equal(["1", "2"], transfers.Select(t => t.FromWarehouse).Distinct().Order());

        // The yard's rods go by truck only, one whose bed takes them; nothing pays for a parcel where it could ride along.
        List<PlannedTransfer> soon = [.. transfers.Where(t => t.DueWeek < Transfers.TruckWeeks)];
        Assert.All(soon, t => Assert.Equal(t.FromWarehouse == "2", t.Carrier == Transfers.TruckOnly));
        Assert.All(transfers.Where(t => t.FromWarehouse == "2"), t => Assert.True(t.LengthM > 2));
        Assert.All(transfers.Where(t => t.DueWeek >= Transfers.TruckWeeks), t => Assert.Null(t.Carrier));
        foreach (var week in soon.GroupBy(t => t.ShipWeek))
        {
            List<PlannedTransfer> loaded = [.. week.Where(t => t.Carrier != Transfers.Parcel)];
            Assert.Equal(loaded.Count > 0, week.First().WeekTrucks > 0);
            Assert.True(loaded.Sum(t => t.Kg) <= week.First().TrucksKg + 1 && loaded.Sum(t => t.Litres) <= week.First().TrucksLitres + 1);
            if (loaded.Max(t => t.LengthM) is double longest) Assert.Contains(TruckType.Common, k => k.LengthM >= longest && week.First().Trucks!.Contains(k.Name));
        }
        Assert.Contains(soon, t => t.Carrier == Transfers.OnTruck);

        // The transfer orders placed and not sent load the same trucks, now: they are due.
        List<OpenTransfer> placed = Rows<OpenTransfer>(Transfers.OpenName);
        Assert.NotEmpty(placed);
        Assert.All(placed, o => Assert.Equal((Transfers.SendNow, 0L, "3"), (o.State, o.ShipWeek!.Value, o.ToWarehouse)));
        PlannedTransfer now = transfers.First(t => t.ShipWeek == 0 && t.Carrier != null);
        // The lake keeps each weight to the gram: a sum of them is the week's within half a gram each.
        List<double> weights = [.. transfers.Where(t => t.ShipWeek == 0 && t.Carrier != null).Select(t => t.Kg), .. placed.Select(o => o.Kg)];
        Assert.Equal(now.WeekKg!.Value, weights.Sum(), 0.0005 * (weights.Count + 1));
        Assert.All(placed.Where(o => o.Carrier != Transfers.Parcel), o => Assert.Equal(now.Trucks, o.Trucks));
        Assert.All(transfers, t => Assert.InRange(t.ShipWeek, Math.Max(t.DueWeek - Transfers.MostEarly, 0), t.DueWeek)); // a little earlier to share a truck, never later

        // Each is demand of the main warehouse, all of it and once.
        List<Peg> pegs = Rows<Peg>(Pegging.Name);
        static double Round(double x) => Math.Round(x, 3);
        Assert.Equal(
            transfers.GroupBy(t => t.ITEMNUM).OrderBy(g => g.Key).Select(g => (g.Key, Round(g.Sum(t => t.Quantity)))),
            pegs.Where(p => p.DemandKind == Pegging.Transfer && !Pegging.IsPlaced(p.DemandRef)).GroupBy(p => p.ITEMNUM).OrderBy(g => g.Key).Select(g => (g.Key, Round(g.Sum(p => p.Quantity)))));
        Assert.All(pegs.Where(p => p.DemandKind == Pegging.Transfer), p => Assert.Contains(p.Warehouse, new[] { "1", "2" }));

        // And so is each transfer order placed, under its PO line, at the warehouse that sends it.
        List<OpenTransfer> orders0 = Rows<OpenTransfer>(Transfers.OpenName);
        Assert.Equal(
            orders0.OrderBy(o => o.PONUM).ThenBy(o => o.POLINE).Select(o => (o.ITEMNUM, o.FromWarehouse, Pegging.PlacedRef(o.ToWarehouse, o.PONUM, o.POLINE), o.Quantity)),
            pegs.Where(p => p.DemandKind == Pegging.Transfer && Pegging.IsPlaced(p.DemandRef)).GroupBy(p => (p.ITEMNUM, p.Warehouse, p.DemandRef))
                .OrderBy(g => g.Key.DemandRef.Split('|')[1]).ThenBy(g => g.Key.DemandRef.Split('|')[2]).Select(g => (g.Key.ITEMNUM, g.Key.Warehouse, g.Key.DemandRef, Round(g.Sum(p => p.Quantity)))));

        // The chain: what the branch's demand met by a transfer order is met by at the sending warehouse, all of it; what no demand needs yet too (an excess there).
        List<PegLink> chain = Rows<PegLink>(PegChain.Name);
        Assert.NotEmpty(chain);
        foreach (OpenTransfer o in orders0)
        {
            double atBranch = pegs.Where(p => p.Warehouse == o.ToWarehouse && p.SupplyKind == Pegging.PoLine && p.SupplyRef == o.PONUM + "|" + o.POLINE).Sum(p => p.Quantity);
            Assert.Equal(Round(atBranch), Round(chain.Where(l => l.Transfer == Pegging.PlacedRef(o.ToWarehouse, o.PONUM, o.POLINE)).Sum(l => l.Quantity)));
        }
        Assert.Contains(chain, l => l.SupplyKind == Pegging.PoLine && l.Transfer.Contains("|W00")); // a PO line at the source, a transfer now, the branch's demand

        // What leaves now is the branch's order now, and it orders nothing else: no vendor sells to it.
        List<SmartOrder> orders = Rows<SmartOrder>(MrpTable.Name);
        Assert.Equal(
            transfers.Where(t => t.ShipWeek == 0).GroupBy(t => t.ITEMNUM).OrderBy(g => g.Key).Select(g => (g.Key, g.Sum(t => t.Quantity))),
            orders.Where(o => o.Warehouse == "3").OrderBy(o => o.ITEMNUM).Select(o => (o.ITEMNUM, o.OrderQty)));
        Assert.All(orders, o => Assert.Equal(o.Warehouse == "3", o.Plan == SmartMrp.Transfer));

        // And no buyer is asked for it.
        string planners = Path.Combine(mock.Root, "overrides.db");
        Worklist worklist = new(Lake, new DecisionStore(planners));
        using DataFrame proposed = worklist.Of(Day)!;
        long undecided = new BuyerOrders(worklist, planners).Open(Day)!.Value.Held.Undecided;
        Assert.True(undecided > 0);
        Assert.Equal(proposed.Height - orders.Count(o => o.Plan == SmartMrp.Transfer), undecided);
    }

    [Fact]
    public void The_network_page_shows_who_sends_what_to_whom()
    {
        using BunitContext page = new();
        AddDesk(page.Services);
        IRenderedComponent<PlanNetwork> shown = page.Render<PlanNetwork>();
        shown.WaitForElement(".map svg", TimeSpan.FromSeconds(20));
        Assert.Equal(["1, MOCK MAIN WAREHOUSE", "2, MOCK LONG GOODS YARD", "3, MOCK REGIONAL BRANCH"], shown.FindAll(".node.site .name").Select(n => n.TextContent));
        Assert.Contains(shown.FindAll(".flow title"), t => t.TextContent.StartsWith("MOCK MAIN WAREHOUSE to MOCK REGIONAL BRANCH, truck"));
        Assert.DoesNotContain(shown.FindAll(".flow title"), t => t.TextContent.StartsWith("MOCK REGIONAL BRANCH to"));
        Assert.NotEmpty(shown.FindAll(".sailing"));
        Assert.Equal("MOCK MAIN WAREHOUSE and MOCK LONG GOODS YARD to MOCK REGIONAL BRANCH", shown.FindAll("h2").Last().TextContent);
        int truck = shown.FindAll(".sailing").ToList().FindIndex(s => s.TextContent.Contains(" truck"));
        shown.FindAll(".sailing")[truck].Click();
        shown.WaitForAssertion(() => Assert.Contains("of long items", shown.Find(".why").TextContent));
        shown.FindAll(".node.site")[2].Click();
        shown.WaitForAssertion(() => Assert.NotEmpty(shown.FindAll(".flow.faded")));
    }

    [Fact]
    public void An_orders_pegs_show_what_meets_its_transfer_at_the_warehouse_that_sends_it()
    {
        using BunitContext page = new();
        page.JSInterop.Mode = JSRuntimeMode.Loose;
        AddDesk(page.Services);
        PlannerDesk desk = page.Services.GetRequiredService<PlannerDesk>();
        // An item the branch is sent by a transfer order, and one it orders now.
        List<OrderRow> rows = desk.Open(Day)!.Rows.ToList();
        PegLink link = Rows<PegLink>(PegChain.Name).First(l => Pegging.IsPlaced(l.Transfer) && l.SupplyKind != "" && rows.Any(r => r.Warehouse == l.Warehouse && r.ITEMNUM == l.ITEMNUM));
        Assert.NotEmpty(desk.Story(Day, link.ITEMNUM, link.Warehouse).Chain!);
        OrderRow row = rows.First(r => r.Warehouse == link.Warehouse && r.ITEMNUM == link.ITEMNUM);
        IRenderedComponent<OrderDetail> shown = page.Render<OrderDetail>(p => p.Add(d => d.Day, Day).Add(d => d.Row, row).Add(d => d.Reasons, []));
        string Pegs(IRenderedComponent<OrderDetail> c) => string.Join(" ", c.FindAll(".pegs").Select(e => e.TextContent));
        void All(IRenderedComponent<OrderDetail> c)
        {
            c.WaitForElement(".pegs", TimeSpan.FromSeconds(20));
            if (c.FindAll("button.plain").FirstOrDefault(b => b.TextContent.StartsWith("Show all")) is not null)
                c.InvokeAsync(() => c.FindAll("button.plain").First(b => b.TextContent.StartsWith("Show all")).Click());
        }
        All(shown);
        shown.WaitForAssertion(() => Assert.Contains($"from warehouse {link.FromWarehouse}: ", Pegs(shown)));
        // The safety stock says where it comes from: the mock keeps no minimum, so it is the one calculated.
        SafetyFacts safety = page.Services.GetRequiredService<QMS.Core.Decisions.ItemDesk>().Safety(Day, row.ITEMNUM, row.Warehouse)!;
        Assert.Equal((QMS.Core.Demand.ItemSafety.Computed, (double?)null), (safety.Source, safety.Floor));
        Assert.EndsWith(" (calculated)", shown.FindAll("dl div").First(d => d.QuerySelector("dt")!.TextContent == "Safety stock").QuerySelector("dd")!.TextContent);

        // At the warehouse that sends it: the transfer order, and what it is for at the branch.
        OrderRow? sender = rows.FirstOrDefault(r => r.Warehouse == link.FromWarehouse && r.ITEMNUM == link.ITEMNUM);
        if (sender != null)
        {
            IRenderedComponent<OrderDetail> there = page.Render<OrderDetail>(p => p.Add(d => d.Day, Day).Add(d => d.Row, sender).Add(d => d.Reasons, []));
            All(there);
            there.WaitForAssertion(() => Assert.Contains($"transfer order {link.Transfer.Split('|')[1]}-{link.Transfer.Split('|')[2]} to warehouse {link.Warehouse}", Pegs(there)));
        }
    }

    [Fact]
    public void The_customer_types_are_the_erps_and_a_manager_ranks_them_and_the_orders_carry_their_priorities()
    {
        Assert.True(mock.ExitCode == 0, mock.Output);
        using BunitContext page = new();
        AddDesk(page.Services);
        CustomerTypeDesk desk = page.Services.GetRequiredService<CustomerTypeDesk>();
        Assert.True(desk.Typed());
        Assert.Equal(["DEALER", "KEY"], desk.List().Select(r => r.CustomerType));
        Assert.All(desk.List(), r => Assert.True(r.Customers > 0 && r.Rank == null));
        Assert.Contains("Required role: Manager", desk.Set(Someone.Planner, "KEY", 1, null));
        Assert.Contains("does not exist in the latest data import", desk.Set(Someone.Manager, "VIP", 1, null));
        Assert.Null(desk.Set(Someone.Manager, "KEY", 1, "key accounts"));

        IRenderedComponent<CustomerTypesPage> shown = page.Render<CustomerTypesPage>();
        shown.WaitForAssertion(() => Assert.Equal("KEY", shown.Find("[aria-label='Customer types'] tbody tr b").TextContent));
        Assert.Contains("key accounts", shown.Find("[aria-label='Customer types'] tbody tr").TextContent);
        Assert.Null(desk.Remove(Someone.Manager, "KEY", "test over"));

        // The orders as the engine reads them: about one in twelve with a priority of its own, every customer's typed.
        PlanLake lake = new(Path.Combine(mock.Root, "lake"));
        LakeStore store = new(lake, new LakeWarehouse(lake), Day);
        using Sources source = new(store);
        List<OrderPriority> ranks = source.OrderPriorities().ToList();
        Assert.Contains(ranks, r => r.Priority is >= 1 and <= 3);
        Assert.Contains(ranks, r => r.CustomerType == "KEY");
    }

    [Fact]
    public void Every_excess_has_a_reason_and_the_business_has_each_reason()
    {
        List<Peg> excess = [.. Rows<Peg>(Pegging.Name).Where(p => p.DemandKind == "" && p.SupplyKind != "")];
        Assert.Equal(Pegging.ExcessReasons.Order(), excess.Select(p => p.DemandRef).Distinct().Order());
        Assert.All(excess.Where(p => p.SupplyKind == Pegging.Planned), p => Assert.Contains(p.DemandRef, new[] { Pegging.LotSize, Pegging.NoDemand }));
    }

    private sealed record Placed(string LORD, string LLINE, string? HCUST);

    [Fact]
    public void The_backtest_measures_the_customers_orders_not_what_a_branch_orders_as_an_internal_customer()
    {
        // The forecast leaves the branch's orders out (they are planned as transfers): so must the demand it is measured against.
        using PastInputs inputs = new(QmsConfig.Load(Path.Combine(mock.Root, "qms.toml")));
        HashSet<string> insiders = [.. new LakeStore(Lake, new LakeWarehouse(Lake), Day).Internal.Select(c => c.CustomerCode)];
        Assert.NotEmpty(insiders);
        using Polars.CSharp.DataFrame raw = new LakeWarehouse(Lake).Read("DEMANDHISTORY_RAW", "LORD", "LLINE", "HCUST");
        HashSet<(string, string)> theirs = [.. raw.AsQueryable<Placed>().ToList().Where(l => l.HCUST != null && insiders.Contains(l.HCUST)).Select(l => (l.LORD, l.LLINE))];
        Assert.NotEmpty(theirs);
        List<OrderLine> measured = inputs.Data.Orders!.ToList();
        Assert.NotEmpty(measured);
        Assert.DoesNotContain(measured, o => theirs.Contains((o.LORD, o.LLINE)));
    }

    [Fact]
    public void Each_safety_stock_says_whether_it_is_computed_or_a_floor_and_where_a_floor_comes_from()
    {
        List<ItemSafety> safeties = Rows<ItemSafety>(SafetyTable.Name);
        Assert.All(safeties, s => Assert.Contains(s.SafetySource, new[] { ItemSafety.Computed, ItemSafety.Floored }));
        Assert.All(safeties.Where(s => s.SafetySource == ItemSafety.Floored), s => Assert.Equal(s.FloorSafetyStock!.Value, s.FinalSafetyStock, 3));
        Assert.All(safeties.Where(s => s.FloorSafetyStock != null), s => Assert.True(s.FloorSafetyStock > 0 && s.FinalSafetyStock >= s.FloorSafetyStock - 1e-3 && s.FloorSource == SafetyFloor.Erp));
    }

    [Fact]
    public void Safety_stock_short_by_the_end_of_the_lead_time_has_its_causes()
    {
        List<PlanException> shortfalls = [.. Rows<PlanException>(PlanExceptions.Name).Where(e => e.Symptom == PlanExceptions.SafetyShort)];
        Assert.NotEmpty(shortfalls);
        ILookup<string, ExceptionCause> causes = Rows<ExceptionCause>(PlanExceptions.Causes).ToLookup(c => c.ExceptionId);
        Assert.All(shortfalls, e => Assert.True(e.NeedDate > Day && e.ShortQty > 0 && causes[e.ExceptionId].Any()));
        // Each is the safety stock pegged to nothing, or to what comes after the lead time.
        List<Peg> safety = [.. Rows<Peg>(Pegging.Name).Where(p => p.DemandKind == Pegging.Safety)];
        Assert.All(shortfalls, e => Assert.Equal(e.ShortQty,
            safety.Where(p => p.ITEMNUM == e.ITEMNUM && p.Warehouse == e.Warehouse && (p.SupplyKind == "" || p.AvailableDate > e.NeedDate)).Sum(p => p.Quantity), 0.01));
    }

    [Fact]
    public void Each_item_with_stock_has_its_most_and_some_are_over_it_by_the_week_and_by_the_cycle_measured()
    {
        List<StockLevel> levels = Rows<StockLevel>(StockHealth.Name);
        Assert.Equal(levels.Count, levels.Select(l => (l.ITEMNUM, l.Warehouse)).Distinct().Count());
        Assert.All(levels, l => Assert.True(l.MaxStock >= l.SafetyStock + l.MinLot - 1e-9 && l.OverStock >= 0 && l.OnHand + l.OnOrder > 0));
        Assert.Contains(levels, l => l.OverStock > 0);
        Assert.Contains(levels, l => l.MeasuredOverStock > 0);
        // A longer cycle allows more: never more over stock by the cycle measured than by the week.
        Assert.All(levels.Where(l => l.MeasuredOverStock != null), l => Assert.True(l.MeasuredOverStock <= l.OverStock + 1e-9));
    }

    [Fact]
    public void The_demand_page_shows_what_surges_and_is_one_of_the_BI_pages()
    {
        using BunitContext page = new();
        page.JSInterop.Mode = JSRuntimeMode.Loose; // the grid loads its script once drawn, sooner or later than the test looks
        page.JSInterop.SetupModule(_ => true).Mode = JSRuntimeMode.Loose;
        AddDesk(page.Services);
        page.Services.AddSingleton<Microsoft.Extensions.Configuration.IConfiguration>(new Microsoft.Extensions.Configuration.ConfigurationManager());
        page.Services.GetRequiredService<Microsoft.AspNetCore.Components.NavigationManager>().NavigateTo("demand");
        IRenderedComponent<Web.Components.Layout.MainLayout> shown = page.Render<Web.Components.Layout.MainLayout>(p => p.Add(l => l.Body, b => { b.OpenComponent<PlanDemand>(0); b.CloseComponent(); }));
        shown.WaitForElement(".item", TimeSpan.FromSeconds(20));
        Assert.Equal(["Demand", "Forecast accuracy", "Backtest", "Return to forecast", "Excess", "Stock health", "Warehouse", "Network"], shown.FindAll(".side a").Select(a => a.TextContent));
        Assert.Equal("BI", shown.Find(".top nav a.active").TextContent);
        Assert.Empty(shown.FindAll(".doubt"));
        Assert.Equal(53, shown.FindAll(".columns .col").Count);

        shown.Find(".item").Click();
        shown.WaitForElement(".detail .pegs", TimeSpan.FromSeconds(20)); // its orders, and the year of weeks
        DemandAlert first = Rows<DemandAlert>(DemandAlerts.Name).Where(a => a.Kind == DemandAlerts.Surge).MaxBy(a => a.ChangeValue)!;
        Assert.Equal(first.ITEMNUM, shown.Find(".detail h2").TextContent);
        page.Services.GetRequiredService<Microsoft.AspNetCore.Components.NavigationManager>().NavigateTo("loading");
        Assert.Equal(["BI"], page.Render<Web.Components.Layout.MainLayout>().FindAll(".top nav a:not(.active)").Select(a => a.TextContent).TakeLast(1));
    }

    [Fact]
    public void An_internal_customers_orders_are_no_demand_and_a_consignment_customers_are()
    {
        using Sources source = Read();
        Assert.Equal(["1 to 3", "2 to 3"], source.Network.Select(n => $"{n.FromWarehouse} to {n.ToWarehouse}").Order());
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", source.Lines().Explain());
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", source.CustomerOrders().Explain());
        using DataFrame raw = DataFrame.ReadIceberg(Lake.Location("DEMANDHISTORY_RAW"));
        var nines = raw.AsQueryable<OrderType>().Where(o => o.HDTYP == "9").ToList();
        HashSet<string> internals = [.. nines.Where(o => o.HCUST == "BR3").Select(o => o.LORD)], consigned = [.. nines.Where(o => o.HCUST != "BR3").Select(o => o.LORD)];
        Assert.True(internals.Count > 0 && consigned.Count > 0);
        HashSet<string> counted = [.. source.CustomerOrders().Select(o => o.LORD).ToList()], every = [.. source.Orders().Select(o => o.LORD).ToList()];
        Assert.False(counted.Overlaps(internals));
        Assert.True(counted.IsSupersetOf(consigned) && every.IsSupersetOf(internals)); // the picks are all of them

        // The main warehouse's safety stock covers the branch's customers too: each piece they ask for, at both.
        double Sum(IQueryable<DemandLine> lines, string warehouse) => lines.Where(l => l.Warehouse == warehouse).Select(l => l.LQORD).ToList().Sum();
        double all = Sum(source.Lines(), "1") + Sum(source.Lines(), "2") + Sum(source.Lines(), "3");
        Assert.Equal(all, Sum(source.EchelonLines(), "1") + Sum(source.EchelonLines(), "2"), 3); // the parts at the one, the rods at the other
        Assert.True(Sum(source.EchelonLines(), "2") > Sum(source.Lines(), "2") && Sum(source.EchelonLines(), "1") > Sum(source.Lines(), "1"));
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", source.EchelonLines().Explain());
        Assert.Equal(Sum(source.Lines(), "3"), Sum(source.EchelonLines(), "3"), 3);
    }

    private sealed record OrderType(string LORD, string HDTYP, string HCUST);

    [Fact]
    public void A_warehouse_is_planned_after_those_it_supplies()
    {
        static SupplyLane Lane(string from, string to) => new(from, to, "v", "Truck");
        Assert.Equal(["b>d,b>e", "a>b,a>c"], SupplyLanes.Levels([Lane("a", "b"), Lane("b", "e"), Lane("a", "c"), Lane("b", "d")])
            .Select(l => string.Join(",", l.Select(n => $"{n.FromWarehouse}>{n.ToWarehouse}"))));
        Assert.Equal([("a", "b"), ("a", "d"), ("b", "d")], SupplyLanes.Supplied([Lane("a", "b"), Lane("b", "d")]).Order());
        // Two sources of one warehouse are planned together, after it; but an item has one source.
        Assert.Equal(["a>c,b>c", "a>b"], SupplyLanes.Levels([Lane("b", "c"), Lane("a", "b"), Lane("a", "c")]).Select(l => string.Join(",", l.Select(n => $"{n.FromWarehouse}>{n.ToWarehouse}"))));
        SupplyLane[] two = [Lane("a", "c"), Lane("b", "c")];
        static IQueryable<WarehouseItem> Kept(params (string Item, string Warehouse)[] at) => at.Select(k => new WarehouseItem(k.Item, k.Warehouse, null, null)).AsPolarsQueryable();
        Assert.Equal([("rod", "b"), ("seal", "a")], Transfers.Laned(two, Kept(("seal", "a"), ("seal", "c"), ("rod", "b"), ("rod", "c"), ("own", "c"))).Select(l => (l.Key.ITEMNUM, l.Value.FromWarehouse)).Order());
        Assert.Contains("one source an item", Assert.Throws<InvalidOperationException>(() => Transfers.Laned(two, Kept(("seal", "a"), ("seal", "b"), ("seal", "c")))).Message);
        Assert.Contains("supplies itself", Assert.Throws<InvalidOperationException>(() => SupplyLanes.Levels([Lane("a", "b"), Lane("b", "a")])).Message);
    }

    private List<Movement> Ledger()
    {
        using DataFrame ledger = DataFrame.ReadIceberg(Lake.Location(MockDatabase.Ledger));
        return ledger.AsQueryable<Movement>().ToList();
    }

    [Fact]
    public void The_stock_is_what_the_ledger_adds_up_to()
    {
        using DataFrame stock = DataFrame.ReadIceberg(Lake.Location("STKOH_IWI_AVAIL"));
        using DataFrame lots = DataFrame.ReadIceberg(Lake.Location("STKOH"));
        Dictionary<string, double> held = stock.AsQueryable<OnHand>().Where(s => s.QTYOH > 0).ToList().ToDictionary(s => $"{s.Warehouse} {s.ITEMNUM}", s => s.QTYOH!.Value);
        Assert.Equal(held.OrderBy(h => h.Key), Ledger().GroupBy(l => $"{l.Warehouse} {l.ITEMNUM}").Select(g => KeyValuePair.Create(g.Key, g.Sum(l => l.QTY))).Where(h => h.Value > 0).OrderBy(h => h.Key));
        Assert.Equal(held.Values.Sum(), lots.AsQueryable<BinStock>().Select(l => l.QTYOH).ToList().Sum());
        Assert.All(Ledger(), l => Assert.True(l.BALANCE >= 0));
    }

    [Theory]
    [InlineData("1")]
    [InlineData("3")]
    public void The_warehouse_worked_back_comes_near_the_ledger(string warehouse)
    {
        var (map, weeks) = Warehouse(warehouse);
        if (warehouse == "1")
        {
            Assert.NotEmpty(map.Pairs);
            Assert.NotEmpty(map.Placeless);
            Assert.True(map.OffTheMap > 0);
            Assert.NotEmpty(Slotting.Of(map).LightUp);
        }

        ILookup<string, Movement> ledger = Ledger().Where(l => l.Warehouse == warehouse).ToLookup(l => l.ITEMNUM);
        ILookup<string, BinLot> lots = weeks.Lots.ToLookup(l => l.ITEMNUM);
        // The branch's rods, wanted faster than they come, wait by the hundred: what it cannot know (below).
        HashSet<string> rods = [.. Ledger().Where(l => l.Warehouse == "2").Select(l => l.ITEMNUM)];
        string[] moved = [.. weeks.Flows.Where(f => f.Step <= weeks.Now && !rods.Contains(f.ITEMNUM)).Select(f => f.ITEMNUM).Distinct()];
        foreach (int step in new[] { weeks.Now, weeks.Now - 4, 0 })
        {
            double True(string item) => ledger[item].LastOrDefault(l => l.TRANS_DATE <= weeks.Buckets[step].End)?.BALANCE ?? 0;
            double[] off = [.. moved.Select(i => Math.Abs(lots[i].Sum(l => l.Pieces[step]) - True(i)))];
            double right = off.Count(o => o < 0.5) / (double)off.Length, pieces = off.Sum() / moved.Sum(True);
            // Kits received and orders that waited are what it cannot know.
            if (step == weeks.Now) Assert.Equal((1, 0), (right, pieces));
            // The branch has some sixty items here: a few orders that waited show.
            else Assert.True(warehouse == "1" ? right > 0.85 && pieces < 0.1 : right > 0.75 && pieces < 0.2, $"step {step}: {right:P0} of the items right, {pieces:P1} of the pieces off");
        }
    }

    [Fact]
    public void The_branch_is_a_fifth_of_the_main_warehouse_and_the_page_goes_from_one_to_the_other()
    {
        BinMap main = Warehouse("1").Map, branch = Warehouse("3").Map;
        static double Floor(BinMap m) => (m.Bins.Max(b => b.X) - m.Bins.Min(b => b.X)) * (m.Bins.Max(b => b.Y) - m.Bins.Min(b => b.Y));
        Assert.InRange(Floor(branch) / Floor(main), 0.14, 0.21);
        Assert.Equal([Slotting.Box, Slotting.Drawer, Slotting.Rack, Slotting.Above, Slotting.Shelf], branch.Sizes!.Values.Select(s => s.Kind).Distinct().Order(StringComparer.Ordinal));
        Assert.NotEmpty(branch.Stock);

        using BunitContext page = new();
        AddDesk(page.Services);
        page.JSInterop.Mode = JSRuntimeMode.Loose;
        page.JSInterop.SetupModule(_ => true).Mode = JSRuntimeMode.Loose;
        IRenderedComponent<PlanBins> shown = page.Render<PlanBins>();
        shown.WaitForAssertion(() => Assert.Equal("Warehouse 1", shown.Find("h1").TextContent), TimeSpan.FromSeconds(20));
        Assert.Equal(["1, MOCK MAIN WAREHOUSE", "3, MOCK REGIONAL BRANCH"], shown.FindAll(".head option").Select(o => o.TextContent));
        shown.FindAll("button").Single(b => b.TextContent == "Weekly projection").Click();
        shown.WaitForElement("input[type=range]", TimeSpan.FromSeconds(20));
        shown.Find(".head select").Change("3");
        shown.WaitForAssertion(() => Assert.Equal("Warehouse 3", shown.Find("h1").TextContent), TimeSpan.FromSeconds(20));
        shown.WaitForAssertion(() => Assert.Contains("stored in bins", shown.Markup), TimeSpan.FromSeconds(20)); // the view stays
        Assert.Contains($"{branch.Bins.Count:N0} bins in", shown.Markup);
    }

    [Fact]
    public void The_same_seed_makes_the_same_business()
    {
        string[] folders = [.. Enumerable.Range(0, 3).Select(i => Path.Combine(mock.Root, $"again{i}"))];
        MockSettings small = MockSettings.Default with { Scale = 0.02, AsOf = new(2025, 6, 30) };
        Mocked[] made = [MockDatabase.Write(folders[0], small), MockDatabase.Write(folders[1], small), MockDatabase.Write(folders[2], small with { Seed = 7 })];
        byte[][] files = [.. made.Select(m => File.ReadAllBytes(m.Database))];
        Assert.True(files[0].AsSpan().SequenceEqual(files[1]));
        Assert.False(files[0].AsSpan().SequenceEqual(files[2]));
        Assert.Throws<IOException>(() => MockDatabase.Write(folders[0], small));
    }

    /// <summary>The repository is public: nothing that names something in the real business may come out of the generator.</summary>
    [WarehouseFact]
    public void Nothing_in_it_is_the_real_businesss()
    {
        HashSet<string> real = Names(WarehouseFactAttribute.Database), invented = Names(Path.Combine(mock.Root, MockDatabase.Database));
        Assert.True(invented.Count > 1000);
        Assert.Empty(invented.Intersect(real));

        static HashSet<string> Names(string database)
        {
            using SqliteConnection source = WarehouseSource.Open(database);
            using SqliteCommand command = source.CreateCommand();
            command.CommandText = """
                SELECT ITEMNUM FROM IIM UNION SELECT VendorCode FROM VENDOR_MASTER UNION SELECT VendorName FROM VENDOR_MASTER UNION SELECT GlobalCode FROM VENDOR_MASTER
                UNION SELECT HCUST FROM DEMANDHISTORY_RAW UNION SELECT LORD FROM DEMANDHISTORY_RAW UNION SELECT PONUM FROM PO_DELIVERY_HISTORY_RAW UNION SELECT PONUM FROM PO_INTRANSIT_RAW
                UNION SELECT WLOC FROM ILM WHERE WLTYP <> 'P' UNION SELECT LDESC FROM IWM UNION SELECT CXPPLC FROM IIM UNION SELECT PGC FROM IIM UNION SELECT ShipmentNum FROM PO_FREIGHT_CHARGE
                """;
            using SqliteDataReader reader = command.ExecuteReader();
            HashSet<string> names = [];
            while (reader.Read())
                if (!reader.IsDBNull(0) && reader.GetString(0).Trim() is { Length: > 0 } name) names.Add(name);
            return names;
        }
    }
}
