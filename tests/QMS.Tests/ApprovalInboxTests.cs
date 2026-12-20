using System.Net.Http.Json;
using Bunit;
using Microsoft.AspNetCore.Components;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Polars.CSharp;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Fcl;
using QMS.Core.Storage;
using QMS.Web;
using QMS.Web.Components.Layout;
using QMS.Web.Components.Pages;

namespace QMS.Tests;

/// <summary>What waits for an approval, wherever it arose, in one list, and counted on every page.</summary>
public sealed class ApprovalInboxTests : IDisposable
{
    private static readonly DateOnly Friday = new(2025, 7, 18), Today = DateOnly.FromDateTime(DateTime.Today);

    private readonly string _root = Directory.CreateTempSubdirectory("qms-inbox-").FullName;
    private readonly BunitContext _page = new();

    private string Planners => Path.Combine(_root, "overrides.db");
    private PlanLake Lake => new(Path.Combine(_root, "lake"));
    private PlannerDesk Desk => _page.Services.GetRequiredService<PlannerDesk>();

    public ApprovalInboxTests()
    {
        Someone.AtDesk(_page.Services, Path.Combine(_root, "lake"), Planners);
        _page.Services.AddSingleton<IConfiguration>(new ConfigurationBuilder().Build());
        _page.JSInterop.Mode = JSRuntimeMode.Loose;
        using DataFrame costs = DataFrame.From<ItemCost>([new("a", 100_000)]);
        Lake.Seed("IIM", costs, byDay: false);
        // An order of 1.1 million; a flight a customer waits for, and one that helps nobody.
        using DataFrame orders = DataFrame.From<SmartOrder>([new("a", "1", "v", "Vessel", "Sea", 11, 60, Friday.AddDays(60), null, "Y", null, "Replenish", "Steady Demand", "Active", 4, 2, 3, 12, 11, 1, "PUMP", "P", Friday)]);
        BlockedFlight rod = new("rod", "1", "v", "Air", "Bridge", 5, 11, Friday.AddDays(11), Friday, "N", 20_000, "Single Demand", "Dormant", -5, 7, 0, 0, 1, "TAPERED ROD", "P", Friday, 3, 12, 10_000);
        using DataFrame flights = DataFrame.From<BlockedFlight>([rod, rod with { ITEMNUM = "tube" }]);
        using DataFrame pegs = DataFrame.From<Peg>([new("rod", "1", Pegging.Order, "77|2", new(2025, 7, 21), Pegging.PoLine, "PO1|1", "v", new(2025, 10, 5), 4, 76)]);
        Lake.Write(MrpTable.Name, orders, Friday);
        Lake.Write(Flights.Name, flights, Friday);
        Lake.Write(Pegging.Name, pegs, Friday);
    }

    public void Dispose()
    {
        _page.Dispose();
        PageWaits.DeleteFolder(_root);
    }

    [Fact]
    public async Task What_waits_is_listed_and_counted_until_it_is_answered()
    {
        ApprovalInbox inbox = _page.Services.GetRequiredService<ApprovalInbox>();
        _page.Services.GetRequiredService<NavigationManager>().NavigateTo("/approvals");
        IRenderedComponent<MainLayout> layout = _page.Render<MainLayout>();
        IRenderedComponent<ApprovalsPage> page = _page.Render<ApprovalsPage>();
        void Counted(int waiting) => layout.WaitForAssertion(() => Assert.Equal(waiting == 0 ? [] : [$"{waiting}"], layout.FindAll(".count").Select(c => c.TextContent)));
        Counted(1);
        WaitingApproval flight = Assert.Single(inbox.List());
        Assert.Equal((ApprovalInbox.Flight, "rod", 5L, 70_000L, Approval.Open, null), (flight.Kind, flight.ITEMNUM, flight.Quantity, flight.Amount, flight.State, flight.Approver));

        // Decided above the amount: the order waits too, seen on every page open.
        PlanLineKey order = new(Friday, "a", "1", "v", "Vessel"), rod = new(Friday, "rod", "1", "v", "Air");
        using (OrderBook book = Desk.Open(Friday)!) Assert.Null(Desk.Decide(Someone.Planner, book, [new(order, 11, null, null)]).Refusal);
        Counted(2);
        page.WaitForAssertion(() => Assert.Equal(["Large order", "Air freight"], page.FindAll("tbody tr td:first-child").Select(c => c.TextContent)));
        Assert.Equal(["large?plan=2025-07-18", "flights?plan=2025-07-18"], page.FindAll("tbody a").Select(a => a.GetAttribute("href")));

        // Asked for, at fewer pieces: it waits for the one asked, who sees that it is theirs.
        long boss = new Approvers(Planners).Save("test", Someone.Admin.Login, "Bo", "Director", 5_000_000, releases: true, ordersLimit: 5_000_000).Id;
        Assert.Null(Desk.Answer(Someone.Planner, new AnswerRequest(rod, Approval.Asked, 3, boss, Today, null), Desk.Flights(Friday)!.Value.Version));
        WaitingApproval asked = inbox.List()[0];
        Assert.Equal((ApprovalInbox.Flight, 3L, "Bo", Today), (asked.Kind, asked.Quantity, asked.Approver, asked.AskedOn));
        page.WaitForAssertion(() => Assert.Contains("Bo", page.Find("[aria-label='Awaiting response']").TextContent));
        Assert.Equal("You", page.Find("[aria-label='Awaiting response'] .tag").TextContent);
        Counted(2);

        // A plan held in the draft comes with them; the same for every account by the API.
        using (DataFrame doubts = DataFrame.From<DemandAlert>([new(DemandAlerts.LinesMissing, "", "", null, null, 8_902, 21_809, 21_809, 21_809, 0, null, null, null, null, null, null, null, Friday)]))
            new LakeStore(Lake, new LakeWarehouse(Lake), Friday).Overwrite(DemandAlerts.Name, doubts);
        Assert.Equal([ApprovalInbox.Flight, ApprovalInbox.Plan, ApprovalInbox.Order], inbox.List().Select(w => w.Kind));
        using (WebApplicationFactory<Program> api = new WebApplicationFactory<Program>().WithWebHostBuilder(b => b.UseSetting("Qms:Lake", Path.Combine(_root, "lake")).UseSetting("Qms:Overrides", Planners)))
            Assert.Equal(inbox.List(), await api.Asking(Planners, QMS.Core.Accounts.Role.Viewer).GetFromJsonAsync<List<WaitingApproval>>("/api/approvals"));

        // Answered, yes or no, nothing of it waits.
        Assert.Null(Desk.Answer(Someone.Planner, new AnswerRequest(rod, Approval.Declined, 3, boss, Today, "no"), Desk.Flights(Friday)!.Value.Version));
        Assert.Null(Desk.Answer(Someone.Planner, new OrderBatch(Friday, [new(order, 11)], Approval.Approved, boss, Today, "yes")));
        Assert.Null(Desk.Release(Someone.Planner, Desk.NextPlan()!.Case, Approval.Declined, boss, Today, "import it again"));
        Assert.Empty(inbox.List());
        Counted(0);
        page.WaitForAssertion(() => Assert.Contains("No approvals are pending", page.Markup));
    }
}
