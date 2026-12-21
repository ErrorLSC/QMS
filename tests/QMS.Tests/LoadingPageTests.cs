using Bunit;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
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
    private sealed record Master(string ITEMNUM, string IDESC, double ISCST = 1_000);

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
        using DataFrame masters = DataFrame.From<Master>([new("rod", "LONG ROD"), new("bit", "BUTTON BIT"), new("nut", "NUT")]);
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
        page.InvokeAsync(() => page.Find("select[aria-label='Week rod PO-1 sails']").Change("2"));
        page.WaitForAssertion(() => Assert.Equal(["Week of 07-28 1 x 20GP ¥135,000"], Sailings()));
        Assert.Contains("−¥87,000 compared with the plan", page.Markup);
        Assert.Contains("Too late for demand", page.Markup);

        // The vendor has the overdue one after all.
        page.InvokeAsync(() => page.FindAll("button").Single(b => b.TextContent == "Reset changes").Click());
        page.InvokeAsync(() => page.FindAll("tr").Single(r => r.TextContent.Contains("PO-4")).QuerySelector("select")!.Change("0"));
        page.WaitForAssertion(() => Assert.Equal(["Week of 07-14 LCL ¥127,000", "Week of 07-28 1 x 20GP ¥135,000"], Sailings()));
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
    public void The_trucks_to_a_warehouse_are_a_lane_of_their_own_tried_and_confirmed()
    {
        Publish();
        // Warehouse 3 is supplied from 1 and 2; parcels 1,500 a week and 20,000 a revenue ton, the common trucks.
        using (DataFrame network = DataFrame.From<SupplyLane>([new("1", "3", "W1", "Truck"), new("2", "3", "W2", "Truck")])) Lake.Seed(SupplyLanes.Table, network, byDay: false);
        QMS.Core.Freight.FreightNode any = new(QMS.Core.Freight.FreightNode.Warehouse, QMS.Core.Freight.FreightNode.Any);
        QMS.Core.Freight.FreightBook book = new(
            [new(QMS.Core.Freight.FreightModes.Courier, any, new(QMS.Core.Freight.FreightNode.Warehouse, "3"), 1_500, 20_000)],
            [.. TruckType.Common.Select(k => new QMS.Core.Freight.FreightUnit(QMS.Core.Freight.FreightModes.Truck, any, any, k.Name, k.Price, k.Kg, k.Litres, k.LengthM))]);
        using (DataFrame tariffs = DataFrame.From<QMS.Core.Freight.FreightTariffRow>(QMS.Core.Freight.FreightUse.Rows(book, Friday))) Lake.Write(QMS.Core.Freight.FreightUse.Name, tariffs, Friday);
        // Week 0: rods of 3 m by truck, a bit along; week 1: nuts by parcel; due beyond the trucks' weeks: when due.
        static PlannedTransfer Sent(string item, string from, long due, long ship, double kg, string? carrier, double? length = null) => new(
            item, from, "3", due, ship, Monday.AddDays(7 * (int)ship), 10, kg, kg / 2, null, null, null, null, Friday, carrier, length);
        using DataFrame sent = DataFrame.From<PlannedTransfer>([
            Sent("rod", "2", 0, 0, 1_500, Transfers.TruckOnly, 3.0), Sent("bit", "1", 1, 0, 100, Transfers.OnTruck), Sent("nut", "1", 1, 1, 50, Transfers.Parcel),
            Sent("bit", "1", 9, 9, 10, null)]);
        Lake.Write(Transfers.Name, sent, Friday);
        using DataFrame placed = DataFrame.From<OpenTransfer>([
            new("T1", "1", "bit", "1", "3", 5, 50, 25, Friday.AddDays(-30), Transfers.SendNow, 0, Monday, Transfers.OnTruck, 1, "2 t", null, null, Friday),
            new("T1", "2", "rod", "2", "3", 5, 500, 250, Friday.AddDays(-30), Transfers.Held, null, null, null, null, null, null, null, Friday)]);
        Lake.Write(Transfers.OpenName, placed, Friday);

        IRenderedComponent<PlanLoading> page = _page.Render<PlanLoading>();
        page.WaitForElement("select[aria-label='Week rod PO-1 sails']");
        Assert.Equal(["Sea from v", "Trucks to warehouse 3"], page.FindAll("label select")[1].Children.Select(o => o.TextContent));
        page.FindAll("label select")[1].Change("truck:3");

        // As the plan has them: a 2 t truck takes the rods and what rides along; the nuts go by parcel, 50 kg are 0.05 revenue tons.
        string[] Weeks() => [.. page.FindAll(".sailing").Select(s => string.Join(" ", s.QuerySelectorAll("b, span:not(.quiet):not(.fill)").Select(x => x.TextContent)))];
        page.WaitForAssertion(() => Assert.Equal(["Week of 07-14 2 t ¥35,000", "Week of 07-21 Parcels ¥2,500"], Weeks()));
        Assert.Equal("82% of the trucks", page.Find(".sailing .fill").GetAttribute("aria-label")); // 1.65 t of 2 t, 82.5 % rounded to even
        Assert.Contains("¥37,500 over 8 weeks", page.Markup);
        Assert.DoesNotContain("compared with the plan", page.Markup);
        Assert.Equal(["bit", "rod", "bit", "rod"], page.FindAll("[aria-label='Transfers'] tbody tr b").Select(b => b.TextContent)); // the order placed first; the one held, in no week
        Assert.Contains("1 further lines are due after the 8 weeks", page.Markup);

        // The bit due in week 1 waits for it: it goes by parcel with the nuts.
        page.Find("select[aria-label='Week bit due 1 leaves']").Change("1");
        page.WaitForAssertion(() => Assert.Contains("+¥2,000 compared with the plan", page.Markup));
        Assert.Equal(["Week of 07-14 2 t ¥35,000", "Week of 07-21 Parcels ¥4,500"], Weeks());

        // The transfer order placed goes in week 1, agreed with the warehouse: every run keeps to it.
        page.Find("select[aria-label='Week bit T1-1 leaves']").Change("1");
        page.WaitForAssertion(() => Assert.False(page.FindAll("button").Single(b => b.TextContent == "Confirm transfer orders").HasAttribute("disabled")));
        page.InvokeAsync(() => page.FindAll("button").Single(b => b.TextContent == "Confirm transfer orders").Click());
        LoadingAgreements settled = new(Path.Combine(_root, "overrides.db"));
        page.WaitForAssertion(() => Assert.Equal(("T1", "1", Monday.AddDays(7)), Assert.Single(settled.Now()) is var a ? (a.PONUM, a.POLINE, a.ShipWeekStart!.Value) : default));

        // The page hears of it: the order is week 1's now, not moved but agreed.
        page.WaitForAssertion(() => Assert.DoesNotContain("T1-1", page.Find("[aria-label='Transfers'] tbody").TextContent));
        page.InvokeAsync(() => page.FindAll(".sailing")[1].Click());
        page.WaitForAssertion(() => Assert.Contains("confirmed", page.FindAll("[aria-label='Transfers'] tbody tr").Single(r => r.TextContent.Contains("T1-1")).TextContent));

        // Optimizing keeps what was moved and agreed: the nuts ride the truck a week early, 1,000 of parcels less 17 of holding.
        page.InvokeAsync(() => page.FindAll("button").Single(b => b.TextContent.StartsWith("Optimize trucks")).Click());
        page.WaitForAssertion(() => Assert.Equal("1 line moved; freight and holding ¥983 lower.", page.Find("[role=status]").TextContent), TimeSpan.FromSeconds(30));
        Assert.Equal(("1", "0"), (page.Find("select[aria-label='Week bit due 1 leaves']").GetAttribute("value"), page.Find("select[aria-label='Week nut due 1 leaves']").GetAttribute("value")));

        // A transfer order confirmed for a week after those trucks are planned for is on no truck here, but listed with its week.
        Assert.Empty(page.FindAll("[aria-label='Transfer orders confirmed later']"));
        Assert.Null(_page.Services.GetRequiredService<LoadingDesk>().Settle(Someone.Planner, Friday, [new SettledLine("T1", "2", 20)]).Message);
        IRenderedComponent<PlanLoading> again = _page.Render<PlanLoading>();
        again.WaitForElement("select[aria-label='Week rod PO-1 sails']");
        again.FindAll("label select")[1].Change("truck:3");
        again.WaitForAssertion(() => Assert.Equal("rod 2 T1-2 5 " + Monday.AddDays(7 * 20).ToString("yyyy-MM-dd"),
            string.Join(" ", again.Find("[aria-label='Transfer orders confirmed later'] tbody tr").Children.Select(c => c.TextContent))));
        Assert.DoesNotContain("T1-2", again.Find("[aria-label='Transfers'] tbody").TextContent);
    }

    [Fact]
    public void A_plan_without_the_charges_says_so()
    {
        IRenderedComponent<PlanLoading> page = _page.Render<PlanLoading>();
        page.WaitForAssertion(() => Assert.Contains("contains no sailings", page.Markup));
    }
}
