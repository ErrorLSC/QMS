using AngleSharp.Dom;
using Bunit;
using Microsoft.Extensions.DependencyInjection;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Eta;
using QMS.Core.Fcl;
using QMS.Core.LeadTime;
using QMS.Core.Storage;
using QMS.Web.Components.Pages;

namespace QMS.Tests;

/// <summary>Orders planners place by hand, which the plan does not propose: by the routes there are, approved where large, and sent to the buyers as the others are.</summary>
public sealed class ManualOrderTests : IDisposable
{
    private sealed record Item(string ITEMNUM, string? IDESC, string? IVEND, string? VNDNAM, string? CXPPLC, string? PGC, double? NETWEIGHT_KG, double? ISCST);

    private sealed record Vendor(string VendorCode, string? VendorName, string TransportMode, long TransportLeadTimeDays, string? IS_ACTIVE, string? GlobalCode);

    private static readonly DateOnly Friday = new(2025, 7, 18), Today = DateOnly.FromDateTime(DateTime.Today);

    private readonly string _root = Directory.CreateTempSubdirectory("qms-manual-").FullName;
    private readonly BunitContext _page = new();

    private string Planners => Path.Combine(_root, "overrides.db");
    private PlanLake Lake => new(Path.Combine(_root, "lake"));
    private Worklist List => _page.Services.GetRequiredService<Worklist>();
    private BuyerOrders Buyers => _page.Services.GetRequiredService<BuyerOrders>();

    public ManualOrderTests()
    {
        File.WriteAllText(Path.Combine(_root, "qms.toml"), "[cargo]\nconsolidated_lines = [\"D\"]\nnever_fly_groups = [\"01\"]\nnever_fly_word = \"ROD\"\nmax_air_kg = 10\n");
        Someone.AtDesk(_page.Services, Path.Combine(_root, "lake"), Planners, Path.Combine(_root, "qms.toml"));
        _page.JSInterop.Mode = JSRuntimeMode.Loose;
        // 100,000 yen a pump; v's trucks are switched off.
        using DataFrame items = DataFrame.From<Item>([new("pump", "PUMP", "v", "Valley", "P", "50", 2, 100_000), new("rod", "LONG ROD 3.66M", "v", "Valley", "D", "01", null, 10), new("lost", "LOST", null, null, "P", "50", 1, 5)]),
            kept = DataFrame.From<WarehouseOrdering>([new("pump", "1", 30, 0, 3, 1), new("rod", "1", 30, 0, 1, 1), new("lost", "1", 30, 0, 1, 1)]),
            vendors = DataFrame.From<Vendor>([new("v", "Valley Works", "Vessel", 30, "Y", "G"), new("v", "Valley Works", "Air", 7, "Y", "G"), new("v", "Valley Works", "Truck", 2, "N", "G")]),
            stock = DataFrame.From<Stock>([new("pump", "1", -10, 0), new("rod", "1", 4, 0)]),
            prepare = DataFrame.From<PrepareStats>([new("pump", "v", "1", 14, 2, 13, 14, 20, 14, 5, Friday), new("rod", "v", "1", 14, 2, 13, 14, 20, 14, 5, Friday)]);
        Lake.Seed("IIM", items, byDay: false);
        Lake.Seed("IWI", kept, byDay: false);
        Lake.Seed("VENDOR_MASTER", vendors, byDay: false);
        Lake.Seed("STKOH_IWI_AVAIL", stock, byDay: false);
        Lake.Write(LeadTimeTables.Prepare, prepare, Friday);
        // It came by truck before that was switched off.
        using DataFrame shipped = DataFrame.From<TransportStats>([new("v", "Truck", "1", 2, 1, 2, 2, 3, 2, 9, null, null, Friday), new("v", "Air", "1", 7, 1, 7, 7, 8, 7, 9, 900, 1_000, Friday)]);
        Lake.Write(LeadTimeTables.Transport, shipped, Friday);
        using DataFrame volumes = DataFrame.From<ItemVolume>([new("pump", 2.3, 9.2, Cargo.FromMaster, Friday)]);
        Lake.Write(Cargo.Name, volumes, Friday);
        // By air: 10 pumps not shipped and a rod nobody weighed; 5 on their way, and 7 for another warehouse, are not of them.
        OpenLine Open(string line, string item, double left, double moving = 0, string warehouse = "1") =>
            new("PO", line, item, warehouse, "v", 10, left, moving, Friday.AddDays(-20), moving > 0 ? Friday.AddDays(-2) : null, "Air", null);
        using DataFrame ordered = DataFrame.From<OpenLine>([Open("1", "pump", 10), Open("2", "rod", 1), Open("3", "pump", 5, 5), Open("4", "pump", 7, warehouse: "2")]);
        Lake.Seed("PO_INTRANSIT_RAW", ordered, byDay: false);
    }

    public void Dispose()
    {
        _page.Dispose();
        PageWaits.DeleteFolder(_root);
    }

    /// <summary>The plan: so many pumps by sea, for which customers wait as long as there are fewer than 10.</summary>
    private void Publish(long sea, params (string Mode, long Quantity)[] more)
    {
        ProposedOrder Order(string mode, long quantity) => new("pump", "1", "v", mode, ProposedOrders.Mrp, "Sea", quantity, 44, Friday.AddDays(44), null, "Y", null, null, "Steady Demand", "Active", -10, 0, 3, 12, 8, 3,
            "PUMP", "P", Friday, null, quantity, 0, null, null, null, null, null, null, null, null);
        using DataFrame rows = DataFrame.From<ProposedOrder>([Order("Vessel", sea), .. more.Select(m => Order(m.Mode, m.Quantity))]);
        Lake.Write(ProposedOrders.Name, rows, Friday);
        using DataFrame mrp = rows.Select("ITEMNUM", "Warehouse", "VendorCode", "TransportMode", "OrderQty");
        Lake.Write(MrpTable.Name, mrp, Friday);
    }

    private static ManualOrder Flown(long quantity, string reason = ReasonCodes.KnownDemand, string? note = null, string mode = "Air") =>
        new(new(Friday, "pump", "1", "v", mode), quantity, "PUMP", "P", 21, Friday.AddDays(21), 3, -10, 0, 3, 8, "Steady Demand", "Active", "prepare Stats, transport VendorMaster", reason, note);

    private string[] ForBuyers() => [.. Buyers.Open(Friday)!.Value.Lines.Select(l => $"{l.Action} {l.ITEMNUM} {l.VendorCode} {l.TransportMode} {l.Quantity}")];

    private static IElement Button(IRenderedComponent<Orders> page, string text) => page.FindAll("button").Single(b => b.TextContent.Trim() == text);

    /// <summary>Clicks it once the page has drawn it and it can be.</summary>
    private static void Click(IRenderedComponent<Orders> page, string text)
    {
        page.WaitForAssertion(() => Assert.False(Button(page, text).HasAttribute("disabled")));
        Button(page, text).Click();
    }

    private IRenderedComponent<Orders> Adding(string item)
    {
        IRenderedComponent<Orders> page = _page.Render<Orders>();
        page.WaitForElement("table");
        Click(page, "Create manual order");
        page.WaitForElement("[aria-label='Item to order']").Input(item);
        Click(page, "Find");
        return page;
    }

    /// <summary>Finds a field and types into it in one go, so that a render between does not leave the handler gone.</summary>
    private static void Type<T>(IRenderedComponent<T> page, string selector, string text) where T : Microsoft.AspNetCore.Components.IComponent =>
        page.InvokeAsync(() => page.Find(selector).Input(text)).GetAwaiter().GetResult();

    [Fact]
    public void An_item_is_ordered_by_a_route_there_is_and_the_buyers_have_it()
    {
        Publish(12);
        IRenderedComponent<Orders> page = Adding("pump"); // one warehouse keeps it: chosen
        page.WaitForElement("[aria-label='v by Air']");
        Assert.True(page.Find("[aria-label='v by Vessel']").HasAttribute("disabled"));
        Assert.Contains("an order for 12 already exists; change that line instead", page.Markup);
        Assert.True(page.Find("[aria-label='v by Truck']").HasAttribute("disabled"));
        Assert.Contains("inactive in the ERP", page.Markup);
        Assert.Contains("2025-08-08", page.Markup); // 14 to prepare, 7 to fly

        page.Find("[aria-label='v by Air']").Change(true);
        Type(page, "[aria-label='Pieces']", "2");
        page.WaitForAssertion(() => Assert.Contains("below the minimum order quantity of 3", page.Markup));
        // 2 kg a piece and the packing, light goods; 1,000 yen a shipment and 900 a kilogram by air, nothing known of the sea's.
        Assert.Contains("approx. 2.3 kg", page.Markup);
        Assert.Contains("approx. 9.2 l", page.Markup);
        Assert.Contains("Awaiting shipment: 2 lines, 23 kg, 92 l, 1 without weight", page.Markup);
        Assert.Contains("oldest order date 2025-06-28", page.Markup);
        Assert.Equal("Total: approx. 4.6 kg, 18.4 l. Freight ¥5,140 if shipped separately, 3% of goods value; ¥4,140 incremental if combined.", page.Find("[aria-label='Shipment totals']").TextContent);
        Assert.Contains("¥4,140 incremental", page.Markup);
        Assert.DoesNotContain("Confirm that air freight is justified", page.Markup);
        Type(page, "[aria-label='Pieces']", "5"); // 11.5 kg, above the 10 the plan flies
        page.WaitForAssertion(() => Assert.Contains("Confirm that air freight is justified", page.Markup));
        Type(page, "[aria-label='Pieces']", "2");
        Assert.True(Button(page, "Order 2").HasAttribute("disabled")); // no reason yet
        Assert.DoesNotContain("Forecast higher", page.Find("[aria-label=Reason]").TextContent); // no reason to order more
        page.Find("[aria-label=Reason]").Change(ReasonCodes.KnownDemand);
        Click(page, "Order 2");
        page.WaitForAssertion(() => Assert.Contains("Order created: pump, 2 pieces from v by Air", page.Markup));
        Assert.Contains("manual", page.Markup);
        Assert.Equal(["new pump v Air 2"], ForBuyers());
        BuyerLine sent = Buyers.Open(Friday)!.Value.Lines.Single();
        Assert.Equal((4.6, 18.4, Cargo.FromMaster), (sent.GrossKg, sent.Litres, sent.WeightFrom));

        // Again by the same route: that line is there now. Changed and cancelled as any other line is.
        Assert.Contains("2 pieces. Change that line", List.Order(Flown(5), null, "planner").Message);
        Assert.Null(List.Decide(new(Flown(1).Line, 4, ReasonCodes.KnownDemand, null), null, "planner").Refusal);
        Assert.Equal(["new pump v Air 4"], ForBuyers());
        Assert.Null(List.Decide(new(Flown(1).Line, 0, ReasonCodes.Budget, null), null, "planner").Refusal);
        Assert.Empty(ForBuyers());
    }

    [Fact]
    public void What_waits_by_each_route_is_added_up_by_the_engine()
    {
        OpenLine[] lines = [new("PO", "1", "a", "1", "v", 10, 4, 0, Friday, null, "Air", null), new("PO", "2", "a", "1", "v", 10, 6, 0, Friday.AddDays(-9), null, "Vessel", null), new("PO", "3", "zz", "1", "v", 1, 1, 0, Friday, null, "Air", null)];
        IQueryable<WaitingCargo> query = ManualOrders.Waiting(lines.AsPolarsQueryable(), new[] { new ItemCargo("a", null, 2, 8, 250, false, false, Cargo.FromMaster, 1) }.AsPolarsQueryable(), "1");
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        Assert.Equal([new WaitingCargo("v", "Air", 2, 8, 32, 1, Friday), new WaitingCargo("v", "Vessel", 1, 12, 48, 0, Friday.AddDays(-9))], query.ToList().OrderBy(w => w.TransportMode));
    }

    [Fact]
    public void What_cannot_be_ordered_is_said()
    {
        Publish(12);
        IRenderedComponent<Orders> page = Adding("rod");
        page.WaitForElement("[aria-label='v by Air']");
        Assert.True(page.Find("[aria-label='v by Air']").HasAttribute("disabled"));
        Assert.Contains("air freight not permitted", page.Markup);
        Assert.Contains("No weight is available", page.Markup);
        Assert.Contains("3.66 m long", page.Markup);
        Assert.False(page.Find("[aria-label='v by Vessel']").HasAttribute("disabled"));
        Type(page, "[aria-label='Item to order']", "lost");
        Click(page, "Find");
        page.WaitForAssertion(() => Assert.Contains("No supply route is defined", page.Markup));
        Type(page, "[aria-label='Item to order']", "nothing");
        Click(page, "Find");
        page.WaitForAssertion(() => Assert.Contains("Item nothing does not exist", page.Markup));

        Assert.Contains("A reason is required", List.Order(Flown(2, reason: ""), null, "planner").Message);
        Assert.Contains("requires a note", List.Order(Flown(2, reason: ReasonCodes.Other), null, "planner").Message);
        Assert.Contains("at least 1", List.Order(Flown(0), null, "planner").Message);
        Assert.Equal(DecisionRefusal.Republished, List.Order(Flown(2), seen: 1, "planner").Refusal);
        Assert.Contains("12 pieces. Change that line", List.Order(Flown(2, mode: "Vessel"), null, "planner").Message);
        Assert.Empty(new ManualOrders(Planners).Of(Friday));
    }

    [Fact]
    public void Above_a_million_it_waits_for_an_approval_and_the_pieces_owed_are_the_plans_first()
    {
        Publish(12); // brings the 10 customers wait for
        new Approvers(Planners).Save("test", "boss@example.com", "Bo", "Supply Director", 0, flights: false, ordersLimit: 5_000_000);
        IRenderedComponent<Orders> page = Adding("pump");
        page.WaitForElement("[aria-label='v by Air']").Change(true);
        Type(page, "[aria-label='Pieces']", "10"); // a million: not above it
        page.WaitForAssertion(() => Assert.Contains("Order 10", page.Markup));
        Type(page, "[aria-label='Pieces']", "11");
        page.Find("[aria-label=Reason]").Change(ReasonCodes.KnownDemand);
        Click(page, "Request approval for 11");
        page.WaitForElement("aside[aria-label='Approval of large orders']");
        Assert.Empty(ForBuyers());
        LargeOrder waiting = Assert.Single(Buyers.Open(Friday)!.Value.Held.Unapproved);
        Assert.Equal((11L, 0L, 1_100_000L), (waiting.Quantity, waiting.Waited, waiting.Amount));

        long boss = new Approvers(Planners).OfOrders().Single().Id;
        Assert.Null(_page.Services.GetRequiredService<OrderApprovals>().RecordAll(new(Friday, [new(waiting.Line, 11)], Approval.Approved, boss, Today, "yes"), "planner"));
        Assert.Equal(["new pump v Air 11"], ForBuyers());
    }

    [Fact]
    public void What_the_plan_leaves_customers_waiting_for_needs_no_approval()
    {
        Publish(4); // 6 of the 10 owed are left
        Assert.Null(List.Order(Flown(16), null, "planner").Refusal); // 10 to fill the stock: a million, not above
        Assert.Equal(["new pump v Air 16"], ForBuyers());
    }

    [Fact]
    public void Published_again_the_order_is_decided_again_or_gives_way_to_the_plans_own()
    {
        Publish(12);
        Assert.Null(List.Order(Flown(2), null, "planner").Refusal);
        Publish(13);
        Assert.Empty(ForBuyers());
        Assert.Equal(1, Buyers.Open(Friday)!.Value.Held.Stale);
        Assert.Null(List.DecideAll(Friday, [new(Flown(2).Line, 2, null, null)], null, "planner").Refusal); // as recommended: the same 2
        Assert.Equal(["new pump v Air 2"], ForBuyers());

        Publish(13, ("Air", 7)); // the plan flies some itself now
        using DataFrame lines = List.Of(Friday)!;
        Assert.Equal(2, lines.Height);
        Assert.Equal([7L, 13], Enumerable.Range(0, 2).Select(i => lines.GetValue<long>(i, "OrderQty")).Order());
        Assert.Empty(ForBuyers());
    }
}
