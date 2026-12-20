using Bunit;
using Microsoft.AspNetCore.Components;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.Storage;
using QMS.Web;
using Microsoft.AspNetCore.Hosting;
using QMS.Web.Components.Pages;

namespace QMS.Tests;

/// <summary>The planners' page on a lake of its own: what it shows, and what a click records.</summary>
public sealed class OrdersPageTests : IDisposable
{
    private static readonly DateOnly Monday = new(2025, 7, 14), Friday = new(2025, 7, 18);

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"qms-web-{Guid.NewGuid():N}");
    private readonly BunitContext _page = new();
    private string Planners => Path.Combine(_root, "overrides.db");
    private PlanLake Lake => new(Path.Combine(_root, "lake"));

    public OrdersPageTests()
    {
        Directory.CreateDirectory(_root);
        Someone.AtDesk(_page.Services, Path.Combine(_root, "lake"), Planners);
        _page.JSInterop.Mode = JSRuntimeMode.Loose;
        using DataFrame costs = DataFrame.From<ItemCost>([new("a", 100), new("b", 20)]);
        Lake.Seed("IIM", costs, byDay: false);
    }

    public void Dispose()
    {
        _page.Dispose();
        PageWaits.DeleteFolder(_root);
    }

    private static ProposedOrder Order(string item, string vendor, string mode, long quantity, long early = 0, string? replacedBy = null, string source = ProposedOrders.Mrp) => new(
        item, "1", vendor, mode, source, mode == "Courier" ? SmartMrp.Bridge : "Sea", quantity, 30, Friday.AddDays(30), Friday.AddDays(10), "N", null, null, "Steady Demand",
        "Active", 4, 2, 3.5, 12, 8, 1, $"SEAL {item}", "P", Friday, null, quantity - early, early, early > 0 ? new(2025, 8, 4) : null, 1, early > 0 ? 9_000 : null,
        early > 0 ? 1 : null, null, early > 0 ? 8_990 : null, early > 0 ? "to share the freight, not due to a shortage" : null, replacedBy);

    private void Publish(DateOnly day, params ProposedOrder[] lines)
    {
        using DataFrame rows = DataFrame.From<ProposedOrder>(lines);
        Lake.Write(ProposedOrders.Name, rows, day);
        // SmartMRP's table gives the days there are.
        using DataFrame mrp = DataFrame.From<SmartOrder>([.. lines.Where(o => o.Source == ProposedOrders.Mrp).Select(o => new SmartOrder(
            o.ITEMNUM, o.Warehouse, o.VendorCode, o.TransportMode, o.Plan, o.OrderQty, o.LeadDays, o.ArrivalDate, o.NeedDate, o.InTime, null, o.OrderReason, o.DemandType, o.ActivityLevel,
            o.AvailableStock, o.OnOrder, o.SafetyStock, o.Forecast_within_LT, o.NetRequirement, o.MOQ, o.ITEMDESC, o.CXPPLC, o.CalcDate))]);
        Lake.Write(MrpTable.Name, mrp, day);
    }

    private void PublishFriday() => Publish(Friday,
        Order("a", "v", "Vessel", 50, early: 20, source: ProposedOrders.Consolidated), Order("a", "x", "Vessel", 33, replacedBy: "consolidation"), Order("b", "v", "Courier", 5),
        Order("c", "w", "Vessel", 7));

    private IRenderedComponent<Orders> Show()
    {
        IRenderedComponent<Orders> page = _page.Render<Orders>();
        page.WaitForElement("table");
        return page;
    }

    private static string[] Items(IRenderedComponent<Orders> page) => [.. page.FindAll(".item b").Select(b => b.TextContent)];

    private List<string> Decided()
    {
        using DataFrame rows = new DecisionStore(Planners).Decisions(Friday, history: true);
        return [.. Enumerable.Range(0, (int)rows.Height).Select(i => $"{rows.GetValue<string>(i, "ITEMNUM")} {rows.GetValue<long>(i, "DecidedQty")} {rows.GetValue<string?>(i, "ReasonCode")}")];
    }

    [Fact]
    public void The_lines_are_shown_with_why_and_what_they_are_worth_and_asked_for_by_the_engine()
    {
        PublishFriday();
        IRenderedComponent<Orders> page = Show();
        Assert.Equal(["b", "a", "c"], Items(page)); // by vendor and mode; the line replaced is not there
        Assert.Contains("3 lines, ¥5,100 at standard cost", page.Markup);
        Assert.Contains("1 MRP sea orders replaced", page.Markup);
        Assert.Contains("30 due + 20 early", page.Markup);

        using OrderBook book = _page.Services.GetRequiredService<PlannerDesk>().Open(Friday)!;
        IQueryable<OrderRow> query = PlannerDesk.Filter(book.Rows, OrderState.Open, ProposedOrders.Mrp, "v", "Courier", " seal B");
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        Assert.Equal(["b"], query.ToList().Select(r => r.ITEMNUM));

        page.Find("input[type=search]").Input("seal c");
        page.WaitForAssertion(() => Assert.Equal(["c"], Items(page)));
        page.Find("input[type=search]").Input("nothing");
        page.WaitForAssertion(() => Assert.Contains("No matching order lines", page.Markup));
    }

    [Fact]
    public void One_click_approves_a_line_and_every_page_open_shows_it()
    {
        PublishFriday();
        IRenderedComponent<Orders> mine = Show(), theirs = Show();
        mine.Find("[aria-label='Approve b']").Click();
        mine.WaitForAssertion(() => Assert.Equal(["a", "c"], Items(mine)));
        theirs.WaitForAssertion(() => Assert.Equal(["a", "c"], Items(theirs)));
        Assert.Equal(["b 5 "], Decided());
    }

    [Fact]
    public void Lines_chosen_are_approved_or_rejected_together_but_never_one_not_shown()
    {
        PublishFriday();
        IRenderedComponent<Orders> page = Show();
        page.Find("[aria-label='Select all shown']").Change(true);
        page.Find("[aria-label=Vendor]").Change("v"); // c is no longer shown, so no longer chosen
        page.WaitForAssertion(() => Assert.Contains("2 selected", page.Markup));
        page.FindAll("button").Single(b => b.TextContent == "Approve as recommended").Click();
        page.WaitForAssertion(() => Assert.Contains("Decisions saved for 2 lines", page.Markup));
        Assert.Equal(["a 50 ", "b 5 "], Decided().Order());

        page.Find("[aria-label=Vendor]").Change("");
        page.WaitForAssertion(() => Assert.Equal(["c"], Items(page)));
        page.Find("[aria-label='Select c']").Change(true);
        Assert.True(page.FindAll("button").Single(b => b.TextContent == "Reject").HasAttribute("disabled")); // not without a reason
        page.Find("[aria-label='Rejection reason']").Change(ReasonCodes.Budget);
        page.FindAll("button").Single(b => b.TextContent == "Reject").Click();
        page.WaitForAssertion(() => Assert.Contains("c 0 budget", Decided()));
    }

    [Fact]
    public void A_container_line_can_be_cut_to_what_is_due_and_the_page_says_when_the_container_no_longer_pays()
    {
        PublishFriday();
        IRenderedComponent<Orders> page = Show();
        page.FindAll(".item").Single(b => b.TextContent.StartsWith('a')).Click();
        page.WaitForAssertion(() => Assert.Contains("No pegging data", page.Markup));
        Assert.Contains("not due to a shortage", page.Find(".why").TextContent);

        page.Find(".decide input[type=number]").Input("40");
        Assert.True(page.Find(".decide [type=submit]").HasAttribute("disabled")); // another quantity needs a reason
        page.WaitForAssertion(() => Assert.Contains("Use due quantity (30)", page.Markup));
        page.FindAll("button").Single(b => b.TextContent.StartsWith("Use due quantity (30)")).Click();
        page.Find(".decide").Submit();
        page.WaitForAssertion(() => Assert.Contains("no longer cost-effective", page.Markup));
        Assert.Equal(["a 30 due_only"], Decided());
        Assert.Contains("Decided by", page.Find(".detail").TextContent);
    }

    [Fact]
    public void A_container_line_with_nothing_due_is_not_called_late_and_can_be_left_for_later()
    {
        Publish(Friday, Order("a", "v", "Vessel", 20, early: 20, source: ProposedOrders.Consolidated), Order("b", "v", "Courier", 5));
        IRenderedComponent<Orders> page = Show();
        Assert.Single(page.FindAll(".late")); // b's
        page.FindAll(".item").Single(b => b.TextContent.StartsWith('a')).Click();
        page.WaitForAssertion(() => Assert.Contains("Set to 0 (nothing due)", page.Markup));
        page.FindAll("button").Single(b => b.TextContent == "Set to 0 (nothing due)").Click();
        page.Find(".decide").Submit();
        page.WaitForAssertion(() => Assert.Equal(["a 0 due_only"], Decided()));
    }

    [Fact]
    public void A_plan_published_again_meanwhile_refuses_the_decision_and_shows_the_new_one()
    {
        PublishFriday();
        IRenderedComponent<Orders> page = Show();
        Publish(Friday, Order("b", "v", "Courier", 9));
        page.Find("[aria-label='Approve b']").Click();
        page.WaitForAssertion(() => Assert.Contains("been republished", page.Find("[role=alert]").TextContent));
        Assert.Equal(["b"], Items(page));
        Assert.Empty(Decided());
    }

    [Fact]
    public void Another_day_is_asked_for_in_the_address_and_one_without_a_plan_says_so()
    {
        Publish(Monday, Order("m", "v", "Vessel", 1));
        PublishFriday();
        NavigationManager address = _page.Services.GetRequiredService<NavigationManager>();
        address.NavigateTo("?plan=2025-07-14");
        Assert.Equal(["m"], Items(Show()));
        address.NavigateTo("?plan=2025-07-15");
        IRenderedComponent<Orders> none = _page.Render<Orders>();
        none.WaitForAssertion(() => Assert.Contains("No published plan exists for 2025-07-15", none.Markup));
    }

    [Fact]
    public void Decisions_on_many_lines_are_recorded_all_or_none()
    {
        PublishFriday();
        Worklist list = new(Lake, new DecisionStore(Planners));
        DecisionRequest Ask(string item, long quantity) => new(new(Friday, item, "1", "v", item == "b" ? "Courier" : "Vessel"), quantity, null, null);
        Assert.Equal(DecisionRefusal.Invalid, list.DecideAll(Friday, [Ask("b", 5), Ask("a", 1)], null, "planner").Refusal); // 1 of 50, no reason
        Assert.Equal(DecisionRefusal.NoSuchLine, list.DecideAll(Friday, [Ask("b", 5), Ask("z", 1)], null, "planner").Refusal);
        Assert.Empty(Decided());
        Assert.Equal(2, list.DecideAll(Friday, [Ask("b", 5), Ask("a", 50)], list.Version(Friday), "planner").Decisions.Count);
    }

    [Fact]
    public async Task The_site_starts_and_serves_its_page_and_styles()
    {
        PublishFriday();
        using WebApplicationFactory<Web.Web> site = new WebApplicationFactory<Web.Web>().WithWebHostBuilder(b => b.UseSetting("Qms:Lake", Path.Combine(_root, "lake")).UseSetting("Qms:Overrides", Planners));
        HttpClient client = site.CreateClient();
        Assert.Contains("_framework/blazor.web", await client.GetStringAsync("/")); // the sign-in, which every page leads to
        Assert.Contains(".detail", await client.GetStringAsync("/app.css"));
    }
}
