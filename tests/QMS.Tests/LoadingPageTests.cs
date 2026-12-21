using Bunit;
using Microsoft.Data.Sqlite;
using Polars.CSharp;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.Network;
using QMS.Core.Storage;
using QMS.Web.Components.Pages;

namespace QMS.Tests;

/// <summary>The loading page: the plan's sailings, a line moved, and the instruction that follows.</summary>
public sealed class LoadingPageTests : IDisposable
{
    private sealed record Master(string ITEMNUM, string IDESC);

    private static readonly DateOnly Friday = new(2025, 7, 18), Monday = new(2025, 7, 14);

    // A container at 100,000 pays from 2.2 t of LCL at 40,000 a ton and 12,000 a shipment; 35,000 a shipment to clear it.
    private static readonly Lane Lane = new(12_000, 40_000, 100_000, Domestic: 35_000);

    private readonly string _root = Path.Combine(Path.GetTempPath(), $"qms-loading-{Guid.NewGuid():N}");
    private readonly BunitContext _page = new();
    private PlanLake Lake => new(Path.Combine(_root, "lake"));

    public LoadingPageTests()
    {
        Directory.CreateDirectory(_root);
        Someone.AtDesk(_page.Services, Path.Combine(_root, "lake"), Path.Combine(_root, "overrides.db"));
        _page.JSInterop.Mode = JSRuntimeMode.Loose;
        using DataFrame masters = DataFrame.From<Master>([new("rod", "LONG ROD"), new("bit", "BUTTON BIT")]);
        Lake.Seed("IIM", masters, byDay: false);
        using DataFrame mrp = DataFrame.From<Master>([new("rod", "x")]); // gives the days there are
        Lake.Write(MrpTable.Name, mrp, Friday);
    }

    public void Dispose()
    {
        _page.Dispose();
        PageWaits.DeleteFolder(_root);
    }

    /// <summary>1 t to load now, needed by the sailing of next week; 1 t held for week 2, 5 t there ready then; 1 t long overdue.</summary>
    private void Publish()
    {
        static OpenCargo Open(string line, string item, double kg, int ready, int? needed = null, int late = 0) => new(
            "PO", line, item, "5", "v", kg / 100, kg, kg / 2, kg * 200, Friday.AddDays(-90), Monday.AddDays(7 * ready - late), needed is int n ? Monday.AddDays(7 * n + 21) : null, 21);
        ConsolidationPlan plan = Consolidation.Plan(
            [], [Open("1", "rod", 1_000, 0, needed: 0), Open("2", "bit", 1_000, 0), Open("3", "rod", 5_000, 2), Open("4", "bit", 1_000, 0, late: 40)],
            new Dictionary<string, Lane> { ["v"] = Lane }, Friday, new ConsolidationSettings());
        using DataFrame open = DataFrame.From<OpenCargoLine>(plan.Open), lanes = DataFrame.From<LaneRow>(plan.Lanes);
        Lake.Write(Consolidation.OpenName, open, Friday);
        Lake.Write(Loading.Lanes, lanes, Friday);
    }

    [Fact]
    public void A_line_moved_is_charged_and_the_instruction_follows()
    {
        Publish();
        IRenderedComponent<PlanLoading> page = _page.Render<PlanLoading>();
        page.WaitForElement(".sailing");
        string[] Sailings() => [.. page.FindAll(".sailing").Select(s => $"{s.Children[0].TextContent} {s.Children[1].TextContent} {s.Children[4].TextContent}")];
        // 1 t LCL: 12,000 + 40,000 + 35,000; 6 t in a container: 100,000 + 35,000.
        Assert.Equal(["Week of 07-14 LCL ¥87,000", "Week of 07-28 1 x 20GP ¥135,000"], Sailings());
        string letter = page.Find("textarea").GetAttribute("value")!;
        Assert.Contains("Please load the following goods for the sailing in the week of 2025-07-14, by LCL:\n- PO PO line 1: rod LONG ROD, 10 pcs, 1000 kg\nTotal: 1,000 kg gross weight.", letter);
        Assert.Contains("Please hold the following goods for a later sailing:\n- PO PO line 2: bit BUTTON BIT, 10 pcs, 1000 kg, for the week of 2025-07-28", letter);
        Assert.Contains("are long overdue. Please advise when they can be shipped:\n- PO PO line 4:", letter);
        Assert.Contains("A container is cheaper from 2.2 t", page.Markup);

        // Into the container of week 2: a shipment saved, but too late for what waits for it.
        page.Find("select[aria-label='Week rod PO-1 sails']").Change("2");
        Assert.Equal(["Week of 07-28 1 x 20GP ¥135,000"], Sailings());
        Assert.Contains("−¥87,000 compared with the plan", page.Markup);
        Assert.Contains("Too late for demand", page.Markup);

        // The vendor has the overdue one after all.
        page.FindAll("button").Single(b => b.TextContent == "Reset changes").Click();
        page.FindAll("tr").Single(r => r.TextContent.Contains("PO-4")).QuerySelector("select")!.Change("0");
        Assert.Equal(["Week of 07-14 LCL ¥127,000", "Week of 07-28 1 x 20GP ¥135,000"], Sailings());
        Assert.Contains("+¥40,000 compared with the plan", page.Markup);
        letter = page.Find("textarea").GetAttribute("value")!;
        Assert.Contains("- PO PO line 4: bit", letter);
        Assert.DoesNotContain("long overdue", letter);
    }

    [Fact]
    public void A_sailing_settled_is_kept_by_every_page_and_the_next_run_and_can_be_left_to_the_plan_again()
    {
        Publish();
        IRenderedComponent<PlanLoading> page = _page.Render<PlanLoading>(), other = _page.Render<PlanLoading>();
        page.WaitForElement(".sailing");
        other.WaitForElement(".sailing");
        AngleSharp.Dom.IElement Button(string text) => page.FindAll("button").Single(b => b.TextContent.StartsWith(text));
        page.FindAll(".sailing")[1].Click();
        page.WaitForElement("select[aria-label='Week bit PO-2 sails']").Change("1"); // planned for week 2
        page.FindAll(".sailing")[1].Click();
        Button("Confirm with vendor").Click();
        page.WaitForAssertion(() => Assert.Contains("This sailing is confirmed", page.Markup));
        other.WaitForAssertion(() => Assert.Equal(3, other.FindAll(".sailing").Count)); // it heard

        LoadingAgreements settled = new(Path.Combine(_root, "overrides.db"));
        LoadingAgreement agreed = Assert.Single(settled.Now());
        Assert.Equal(("PO", "2", (DateOnly?)new DateOnly(2025, 7, 21)), (agreed.PONUM, agreed.POLINE, agreed.ShipWeekStart));
        Button("Remove confirmation").Click();
        page.WaitForAssertion(() => Assert.Equal(2, page.FindAll(".sailing").Count));
        Assert.Empty(settled.Now());
    }

    [Fact]
    public void Planning_again_undoes_what_costs_more_but_not_what_the_planner_moved()
    {
        Publish();
        IRenderedComponent<PlanLoading> page = _page.Render<PlanLoading>();
        page.WaitForElement(".sailing");
        void Again() => page.FindAll("button").Single(b => b.TextContent.StartsWith("Optimize sailings")).Click();
        Again();
        page.WaitForAssertion(() => Assert.Contains("No cheaper schedule", page.Markup), TimeSpan.FromSeconds(20));
        page.FindAll(".sailing")[1].Click();
        page.WaitForElement("select[aria-label='Week bit PO-2 sails']").Change("0"); // a shipment the plan would save
        page.FindAll(".sailing")[0].Click();
        Again();
        page.WaitForAssertion(() => Assert.Contains("No cheaper schedule", page.Markup), TimeSpan.FromSeconds(20));
        Assert.Equal("0", page.Find("select[aria-label='Week bit PO-2 sails']").GetAttribute("value"));
    }

    [Fact]
    public void The_trucks_to_a_warehouse_are_a_lane_of_their_own()
    {
        Publish();
        // Week 0: rods by a 4 t truck, a bit along on it, a bit by parcel; week 1: parcels; due beyond the trucks' weeks: when due.
        static PlannedTransfer Sent(string item, string from, long due, long ship, double kg, string? carrier, long? trucks, string? names, double? weekKg) => new(
            item, from, "3", due, ship, Monday.AddDays(7 * (int)ship), 10, kg, kg / 2, trucks, weekKg, weekKg / 2, trucks > 0 ? 50_000 : 1_500, Friday,
            carrier, null, names, trucks > 0 ? 4_000 : null, trucks > 0 ? 30_000 : null);
        using DataFrame sent = DataFrame.From<PlannedTransfer>([
            Sent("rod", "1", 0, 0, 2_000, QMS.Core.Network.Transfers.TruckOnly, 1, "4 t", 2_200), Sent("bit", "2", 1, 0, 100, QMS.Core.Network.Transfers.OnTruck, 1, "4 t", 2_200),
            Sent("bit", "1", 0, 0, 100, QMS.Core.Network.Transfers.Parcel, 1, "4 t", 2_200), Sent("rod", "1", 1, 1, 50, QMS.Core.Network.Transfers.Parcel, 0, "", 50),
            Sent("bit", "1", 9, 9, 10, null, null, null, null)]);
        Lake.Write(QMS.Core.Network.Transfers.Name, sent, Friday);
        using DataFrame placed = DataFrame.From<OpenTransfer>([
            new("T1", "1", "bit", "1", "3", 5, 50, 25, Friday.AddDays(-30), QMS.Core.Network.Transfers.SendNow, 0, Monday, QMS.Core.Network.Transfers.OnTruck, 1, "4 t", 2_200, 50_000, Friday),
            new("T1", "2", "rod", "2", "3", 5, 500, 250, Friday.AddDays(-30), QMS.Core.Network.Transfers.Held, null, null, null, null, null, null, null, Friday)]);
        Lake.Write(QMS.Core.Network.Transfers.OpenName, placed, Friday);

        IRenderedComponent<PlanLoading> page = _page.Render<PlanLoading>();
        page.WaitForElement("select[aria-label='Week rod PO-1 sails']");
        Assert.Equal(["Sea from v", "Trucks to warehouse 3"], page.FindAll("label select")[1].Children.Select(o => o.TextContent));
        page.FindAll("label select")[1].Change("truck:3");

        page.WaitForAssertion(() => Assert.Equal(["Week of 07-14 4 t ¥50,000", "Week of 07-21 Parcels ¥1,500"],
            page.FindAll(".sailing").Select(s => string.Join(" ", s.QuerySelectorAll("b, span:not(.quiet):not(.fill)").Select(x => x.TextContent)))));
        Assert.Equal("54% of the trucks", page.Find(".sailing .fill").GetAttribute("aria-label")); // 2.15 t of 4 t on it, the order placed too: the parcel is not
        Assert.Equal([("bit", "Truck"), ("rod", "Truck"), ("bit", "Truck"), ("bit", "Parcel")],
            page.FindAll("[aria-label='Transfers'] tbody tr").Select(r => (r.QuerySelector("b")!.TextContent, r.Children[^1].TextContent)));
        Assert.Contains("07-21 (early)", page.Find("[aria-label='Transfers'] tbody").TextContent);
        Assert.Contains("1 further lines are due after the 8 weeks", page.Markup);
        Assert.Contains("T1-1", page.Find("[aria-label='Transfers'] tbody tr").TextContent); // the order placed, first
        Assert.Contains("1 transfer orders are held", page.Markup);
        page.FindAll(".sailing")[1].Click();
        page.WaitForAssertion(() => Assert.Equal(["rod"], page.FindAll("[aria-label='Transfers'] tbody tr b").Select(b => b.TextContent)));
    }

    [Fact]
    public void A_plan_without_the_charges_says_so()
    {
        IRenderedComponent<PlanLoading> page = _page.Render<PlanLoading>();
        page.WaitForAssertion(() => Assert.Contains("contains no sailings", page.Markup));
    }
}
