using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using Bunit;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using Polars.CSharp;
using QMS.Core.Accounts;
using QMS.Core.Decisions;
using QMS.Core.Scenarios;
using QMS.Core.Storage;
using QMS.Web;
using QMS.Web.Components;
using QMS.Web.Components.Pages;

namespace QMS.Tests;

/// <summary>Who may do what, at the desks themselves: whatever a page shows or hides.</summary>
public sealed class RightsTests : IDisposable
{
    private static readonly DateOnly Friday = new(2025, 7, 18);

    private readonly string _root = Directory.CreateTempSubdirectory("qms-rights-").FullName;
    private readonly BunitContext _page = new();
    private Person _who = Someone.Viewer;

    private string File => Path.Combine(_root, "overrides.db");

    public RightsTests()
    {
        _page.JSInterop.Mode = JSRuntimeMode.Loose;
        Someone.AtDesk(_page.Services, Path.Combine(_root, "lake"), File, who: () => _who);
    }

    public void Dispose()
    {
        _page.Dispose();
        SqliteConnection.ClearAllPools();
        PageWaits.DeleteFolder(_root);
    }

    private T The<T>() where T : notnull => _page.Services.GetRequiredService<T>();

    [Fact]
    public void A_desk_refuses_whoever_lacks_the_right()
    {
        ScenarioDesk scenarios = The<ScenarioDesk>();
        PlannerDesk orders = The<PlannerDesk>();
        OrderBook none = new(Friday, 1, null!, null!, 0); // refused before it is looked at
        Standing standing = new(1, Standing.Priority, "", "", "", "", "", Friday, Friday, null, null);
        PlanLineKey line = new(Friday, "a", "1", "v", "Air");
        foreach (Person nobody in new[] { Someone.Viewer, Person.Nobody })
            Assert.All(new[]
            {
                scenarios.Create(nobody, "s", null).Refusal, scenarios.Start(nobody, 1), scenarios.Discard(nobody, 1), scenarios.Publish(nobody, 1, 30).Refusal, scenarios.Withdraw(nobody, 1, "r", null),
                scenarios.Set(nobody, 1, (NewForecast)null!), scenarios.Set(nobody, 1, (ScenarioOverlay)null!), scenarios.Remove(nobody, 1, (ScenarioOverlay)null!), scenarios.Remove(nobody, 1, new ForecastEntry([new("a", "1", Friday, Friday, 1, "w")])),
                scenarios.Remove(nobody, 1, new QMS.Core.Route.RoutePriority("a", null, null, null, 1, "", null)), scenarios.End(nobody, standing, Friday, "r", null), The<InputDesk>().End(nobody, Standing.Priority, 1, null, "r", null), The<OrdersDesk>().Order(nobody, line, 1, "r", null, 1).Message,
                orders.Decide(nobody, none, []).Message, orders.Order(nobody, none, null!).Message, orders.Drop(nobody, line, "r", null, 1), orders.Settle(nobody, Friday, [], _ => 1), orders.Release(nobody, Friday, []),
                orders.Answer(nobody, new OrderBatch(Friday, [], Approval.Approved, 1, Friday, "yes")), orders.Answer(nobody, new BatchRequest(Friday, [], Approval.Asked, 1, Friday, null), 1),
                The<QMS.Core.Runs.RunDesk>().Import(nobody).Refusal, The<QMS.Core.Runs.RunDesk>().Run(nobody, Friday).Refusal, The<QMS.Core.Runs.RunDesk>().PublishDraft(nobody, null).Refusal, The<QMS.Core.Runs.RunDesk>().DiscardDraft(nobody), The<QMS.Core.Runs.BacktestDesk>().Run(nobody, "plan").Refusal, The<QMS.Core.Runs.DataSummaryDesk>().SetLimits(nobody, new(2, 2, 2)),
                The<AccountDesk>().Add(nobody, "x@example.org", "X", Role.Admin, "a long enough one"), The<AccountDesk>().Retire(nobody, "x@example.org"),
            }, r => Assert.Matches("^(You are not authorized|Your session has ended)", r));
        Assert.Empty(The<ScenarioStore>().List());

        Assert.Null(scenarios.Create(Someone.Planner, "s", null).Refusal);
        Assert.Equal(Someone.Planner.Login, Assert.Single(The<ScenarioStore>().List()).CreatedBy);
        Assert.All(Enum.GetValues<Right>(), r => Assert.NotNull(Someone.Viewer.Lacks(r))); // each is placed, and said
        Assert.Contains("Required role: Manager", scenarios.Publish(Someone.Planner, 1, 30).Refusal);
        Assert.Contains("Required role: Manager", scenarios.End(Someone.Planner, standing, Friday, "r", null));
        Assert.Contains("Required role: Admin", The<AccountDesk>().Change(Someone.Manager, "x@example.org", "X", Role.Admin));
    }

    [Fact]
    public void An_approver_signed_in_answers_themselves_and_a_planner_records_what_another_wrote()
    {
        Approver sam = The<Approvers>().Save("test", Someone.Viewer.Login, "Sam", "Director", 100);
        IRenderedComponent<AnswerForm> Form(Person who)
        {
            _who = who;
            _ = The<Session>().Now; // as a page of their own would begin
            return _page.Render<AnswerForm>(p => p.Add(f => f.Approvers, [sam]).Add(f => f.Subject, "s").Add(f => f.Letter, to => "Dear " + to).Add(f => f.Approve, "Yes"));
        }
        IRenderedComponent<AnswerForm> own = Form(Someone.Viewer), planner = Form(Someone.Planner), neither = Form(new("x@example.org", "X", Role.Viewer));
        Assert.Contains("Your decision, Sam", own.Markup);
        Assert.Empty(own.FindAll("textarea"));
        Assert.False(own.Find("button.primary").HasAttribute("disabled"));
        Assert.Contains("Email to Sam", planner.Markup);
        Assert.True(planner.Find("button.primary").HasAttribute("disabled")); // until it says what they wrote
        Assert.Empty(neither.FindAll("button"));
    }

    [Fact]
    public void An_administrator_makes_accounts_and_gives_passwords_to_be_changed()
    {
        The<AccountStore>().Save(Someone.Admin.Login, Someone.Admin.Name, Role.Admin, "test");
        Assert.Contains("not authorized to manage accounts", _page.Render<AccountsPage>().Markup);
        _who = Someone.Admin;
        IRenderedComponent<AccountsPage> page = _page.Render<AccountsPage>();
        page.Find("[aria-label='Email']").Input("bo@example.org");
        page.Find("[aria-label='Name']").Input("Bo");
        page.Find("[aria-label='Role']").Change("Planner");
        page.Find("[aria-label='Initial password']").Input("a first long one");
        page.FindAll("form").Last().Submit();
        Assert.Contains("Account Bo was created", page.Markup);
        Account bo = The<AccountStore>().SignIn("bo@example.org", "a first long one").Account!;
        Assert.True(bo is { MustChange: true, Role: Role.Planner });

        page.Find("[aria-label='Edit Bo']").Click();
        page.Find("[aria-label='Account role']").Change("Manager");
        page.FindAll("form.entry").First().Submit();
        Assert.Equal(Role.Manager, The<AccountStore>().Find("bo@example.org")!.Role);
        Assert.Contains("cannot deactivate your own", The<AccountDesk>().Retire(Someone.Admin, Someone.Admin.Login));
        Assert.Equal(Someone.Admin.Login, The<AccountStore>().Events("bo@example.org")[0].By);
    }

    [Fact]
    public async Task The_API_answers_a_token_and_lets_its_holder_do_what_their_role_may()
    {
        using WebApplicationFactory<Program> api = new WebApplicationFactory<Program>().WithWebHostBuilder(b => b.UseSetting("Qms:Lake", Path.Combine(_root, "lake")).UseSetting("Qms:Overrides", File));
        HttpClient stranger = api.CreateClient();
        Assert.Equal(HttpStatusCode.Unauthorized, (await stranger.GetAsync("/api/scenarios")).StatusCode);
        Assert.Equal(HttpStatusCode.Unauthorized, (await stranger.PostAsJsonAsync("/api/scenarios", new { Name = "s" })).StatusCode);
        stranger.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", "qms_0000");
        Assert.Equal(HttpStatusCode.Unauthorized, (await stranger.GetAsync("/api/scenarios")).StatusCode);

        HttpClient viewer = api.Asking(File, Role.Viewer), planner = api.Asking(File);
        Assert.Equal(HttpStatusCode.OK, (await viewer.GetAsync("/api/scenarios")).StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, (await viewer.PostAsJsonAsync("/api/scenarios", new { Name = "s" })).StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, (await viewer.PostAsJsonAsync("/api/decisions", new { Day = Friday })).StatusCode);
        Assert.Equal(HttpStatusCode.Created, (await planner.PostAsJsonAsync("/api/scenarios", new { Name = "s" })).StatusCode);
        Assert.Equal(Someone.Planner.Login, Assert.Single(The<ScenarioStore>().List()).CreatedBy);

        The<AccountStore>().EndToken(Someone.Planner.Login, "test");
        Assert.Equal(HttpStatusCode.Unauthorized, (await planner.GetAsync("/api/scenarios")).StatusCode);
    }

    [Fact]
    public void An_administrator_says_who_approves_what_and_each_change_is_kept()
    {
        ApproverDesk desk = The<ApproverDesk>();
        ApproverTerms terms = new("sam@example.org", "Sam", "Director", FlightsLimit: 500);
        foreach (Person other in new[] { Someone.Viewer, Someone.Planner, Someone.Manager, Person.Nobody })
            Assert.All(new[] { desk.Save(other, terms).Refusal, desk.Retire(other, "lsc@example.com"), desk.SetAbove(other, 1), desk.Events(other).Refusal }, Assert.NotNull);
        Assert.Equal(["LSC"], desk.List().Select(a => a.Name));
        Assert.Equal(1_000_000, desk.Above);
        Assert.Contains("at least one approval authority", desk.Save(Someone.Admin, terms with { FlightsLimit = null }).Refusal);

        _who = Someone.Viewer;
        Assert.Empty(_page.Render<ApproversPage>().FindAll("form"));
        _who = Someone.Admin;
        _ = The<Session>().Now;
        IRenderedComponent<ApproversPage> page = _page.Render<ApproversPage>();
        page.Find("[aria-label='Email']").Input("sam@example.org");
        page.Find("[aria-label='Name']").Input("Sam");
        page.Find("[aria-label='Job title']").Input("Director");
        Assert.True(page.Find("button.primary").HasAttribute("disabled")); // they may approve nothing yet
        page.Find("[aria-label='Order limit']").Input("2000000");
        page.FindAll("form").First().Submit();
        Assert.Equal(new ApproverTerms("sam@example.org", "Sam", "Director", null, 2_000_000), ApproverDesk.Terms(desk.List().Single(a => a.Name == "Sam")));

        page.Find("[aria-label='Edit Sam']").Click();
        page.Find("[aria-label='Plan approval']").Change(true);
        page.FindAll("form").First().Submit();
        Assert.True(desk.List().Single(a => a.Name == "Sam") is { Releases: true, OrdersLimit: 2_000_000, Flights: false });
        Assert.Null(desk.Save(Someone.Admin, ApproverDesk.Terms(desk.List().Single(a => a.Name == "Sam"))).Refusal); // the same: nothing to keep
        page.Find("[aria-label='Approval threshold']").Input("500000");
        page.FindAll("form").Last().Submit();
        page.Find("[aria-label='Edit Sam']").Click();
        page.FindAll("button").Single(b => b.TextContent == "Deactivate approver").Click();

        List<ApproverEvent> events = desk.Events(Someone.Admin).Events;
        Assert.Equal(["deactivated", "an order above 500000 yen of replenishment needs an approval", "changed: Sam, Director, orders up to ¥2,000,000, plan approval", "added: Sam, Director, orders up to ¥2,000,000",
            "an order above 1000000 yen of replenishment needs an approval"], events.Select(e => e.What));
        Assert.All(events.SkipLast(1), e => Assert.Equal(Someone.Admin.Login, e.By));
    }

    [Fact]
    public async Task The_API_keeps_the_approvers_by_the_same_rules_as_the_page()
    {
        using WebApplicationFactory<Program> api = new WebApplicationFactory<Program>().WithWebHostBuilder(b => b.UseSetting("Qms:Lake", Path.Combine(_root, "lake")).UseSetting("Qms:Overrides", File));
        HttpClient manager = api.Asking(File, Role.Manager), admin = api.Asking(File, Role.Admin);
        ApproverTerms sam = new("sam@example.org", "Sam", "Director", OrdersLimit: 2_000_000);
        Assert.Equal(["LSC"], (await manager.GetFromJsonAsync<List<Approver>>("/api/approvers"))!.Select(a => a.Name));
        foreach (HttpResponseMessage refused in new[]
            { await manager.PostAsJsonAsync("/api/approvers", sam), await manager.DeleteAsync("/api/approvers/lsc@example.com"), await manager.PutAsJsonAsync("/api/approvers/threshold", new { Above = 1 }), await manager.GetAsync("/api/approvers/events") })
            Assert.Equal(HttpStatusCode.Forbidden, refused.StatusCode);

        Assert.Equal(HttpStatusCode.OK, (await admin.PostAsJsonAsync("/api/approvers", sam)).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await admin.PostAsJsonAsync("/api/approvers", new { Email = "no address" })).StatusCode);
        Assert.Equal(HttpStatusCode.NoContent, (await admin.PutAsJsonAsync("/api/approvers/threshold", new { Above = 500_000 })).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await admin.PutAsJsonAsync("/api/approvers/threshold", new { })).StatusCode);
        Assert.Equal(HttpStatusCode.NoContent, (await admin.DeleteAsync("/api/approvers/sam@example.org")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await admin.DeleteAsync("/api/approvers/nobody@example.org")).StatusCode);
        Assert.Equal(["LSC"], The<ApproverDesk>().List().Select(a => a.Name));
        Assert.Equal(500_000, The<ApproverDesk>().Above);
        Assert.Equal(Someone.Admin.Login, The<ApproverDesk>().Events(Someone.Admin).Events[0].By);
    }

    private sealed record Item(string ITEMNUM, string IDESC);

    private sealed record Kept(string ITEMNUM, string Warehouse);

    private sealed record Stock(string ITEMNUM, string Warehouse, double? QTYOH, double? IONOD);

    private void Masters()
    {
        PlanLake lake = The<PlanLake>();
        using DataFrame items = DataFrame.From<Item>([new("a", "Rod"), new("b", "Bit"), new("c", "Bolt")]), kept = DataFrame.From<Kept>([new("a", "1"), new("a", "2"), new("b", "1")]),
            stock = DataFrame.From<Stock>([new("a", "1", 5, 2), new("a", "2", 7, null), new("b", "1", null, null)]);
        lake.Seed("IIM", items, byDay: false);
        lake.Seed("IWI", kept, byDay: false);
        lake.Seed("STKOH_IWI_AVAIL", stock, byDay: false);
    }

    [Fact]
    public void A_planner_leaves_items_leavingafter_a_look_at_what_they_have_and_takes_them_back()
    {
        Masters();
        InactiveDesk desk = The<InactiveDesk>();
        foreach (Person other in new[] { Someone.Viewer, Person.Nobody })
            Assert.All(new[] { desk.LeaveOut(other, new(["a"], null, "discontinued")).Refusal, desk.TakeBack(other, ["a"], null).Refusal }, Assert.NotNull);
        Assert.Equal([new("a", "Rod", 12, 2, false), new("b", "Bit", 0, 0, false), new("c", "Bolt", null, null, false)], desk.Look(["a", " b", "a", "c"], null).Found);
        Assert.Equal(new ItemGlance("a", "Rod", 7, 0, false), Assert.Single(desk.Look(["a"], "2").Found));
        Assert.Contains("item master: x, y", desk.LeaveOut(Someone.Planner, new(["a", "x", "y"], null, "discontinued")).Refusal);
        Assert.Contains("Warehouse 9 does not exist", desk.LeaveOut(Someone.Planner, new(["a"], "9", "discontinued")).Refusal);
        Assert.Contains("A reason is required", desk.LeaveOut(Someone.Planner, new(["a"])).Refusal);
        Assert.NotNull(desk.LeaveOut(Someone.Planner, new(["a"], null, "other")).Refusal); // to be written out
        Assert.Empty(desk.Now());

        _who = Someone.Viewer;
        IRenderedComponent<LeftOutPage> seen = _page.Render<LeftOutPage>();
        seen.WaitForAssertion(() => Assert.Contains("No items are excluded", seen.Markup));
        Assert.Empty(seen.FindAll("form"));
        _who = Someone.Planner;
        _ = The<Session>().Now;
        IRenderedComponent<LeftOutPage> page = _page.Render<LeftOutPage>();
        page.WaitForElement("[aria-label='Item numbers']").Input("a, b");
        page.WaitForElement("form button:not([disabled])");
        page.FindAll("form").First().Submit();
        page.WaitForAssertion(() => Assert.Contains("These items have stock or open orders", page.Markup));
        page.WaitForAssertion(() => Assert.False(page.FindAll("button").Single(b => b.TextContent == "Check items").HasAttribute("disabled")));
        page.Find("[aria-label='Reason']").Change("direct_shipment");
        page.FindAll("form").Last().Submit();
        page.WaitForAssertion(() => Assert.Contains("2 items excluded from the next planning run", page.Markup));
        Assert.Equal([("a", "Direct shipment to customer", Someone.Planner.Login), ("b", "Direct shipment to customer", Someone.Planner.Login)],
            desk.Now().Select(i => (i.Item.ITEMNUM, i.Item.Reason, i.Item.SetBy)));

        // Out everywhere is out in each warehouse already, and is taken back as it was left out.
        Assert.Equal((0, null), desk.LeaveOut(Someone.Planner, new(["a"], "1", "discontinued")));
        Assert.Contains("Not excluded in warehouse 1: a", desk.TakeBack(Someone.Planner, ["a"], "1").Refusal);
        page.WaitForAssertion(() => Assert.False(page.Find("[aria-label='Reinstate a']").HasAttribute("disabled")));
        page.Find("[aria-label='Reinstate a']").Click();
        page.WaitForAssertion(() => Assert.Contains("a will be included", page.Markup));
        Assert.Equal("b", Assert.Single(desk.Now()).Item.ITEMNUM);
        Assert.Equal(("a", Someone.Planner.Login), (Assert.Single(desk.Past()).ITEMNUM, desk.Past()[0].EndedBy));
    }

    [Fact]
    public void A_manager_keeps_the_reasons_and_every_list_keeps_its_Other()
    {
        ReasonDesk desk = The<ReasonDesk>();
        ReasonTerms terms = new(InputReasons.Prepare, null, "New tooling at the vendor");
        foreach (Person other in new[] { Someone.Viewer, Someone.Planner, Person.Nobody })
            Assert.All(new[] { desk.Save(other, terms).Refusal, desk.Retire(other, InputReasons.Prepare, "material"), desk.Events(other).Refusal }, Assert.NotNull);
        Assert.Equal([ReasonDesk.Order, .. InputReasons.Uses.Order()], ReasonDesk.Uses.Select(u => u.Use).OrderBy(u => u != ReasonDesk.Order).ThenBy(u => u));
        Assert.All(ReasonDesk.Uses, u =>
        {
            Assert.Contains("is required in every category", desk.Retire(Someone.Manager, u.Use, ReasonCodes.Other));
            Assert.Contains("is required in every category", desk.Save(Someone.Manager, new(u.Use, ReasonCodes.Other, "Other", NeedsNote: false)).Refusal);
            Assert.Null(desk.Save(Someone.Manager, new(u.Use, ReasonCodes.Other, desk.List(u.Use).Single(r => r.Code == ReasonCodes.Other).Label, NeedsNote: true)).Refusal);
        });
        Assert.Empty(desk.Events(Someone.Manager).Events); // nothing was changed

        Assert.Equal("new_tooling_at_the", desk.Save(Someone.Manager, terms).Saved!.Code);
        Assert.Equal("new_tooling_at_the_2", desk.Save(Someone.Manager, terms).Saved!.Code);
        Assert.Equal("reason", desk.Save(Someone.Manager, terms with { Label = "模具" }).Saved!.Code);
        Assert.All(ReasonDesk.Uses, u => Assert.Equal(ReasonCodes.Other, desk.List(u.Use)[^1].Code)); // last, whatever is added
        Assert.Contains("Unknown reason category", desk.Save(Someone.Manager, terms with { For = "nothing" }).Refusal);

        _who = Someone.Planner;
        Assert.Empty(_page.Render<ReasonsPage>().FindAll("form"));
        _who = Someone.Manager;
        _ = The<Session>().Now;
        IRenderedComponent<ReasonsPage> page = _page.Render<ReasonsPage>();
        page.Find("[aria-label='Description']").Input("The customer pays in advance");
        page.Find("form").Submit();
        Reason added = The<DecisionStore>().Reasons().Single(r => r.Label == "The customer pays in advance");
        page.Find("[aria-label='Edit The customer pays in advance']").Click();
        page.FindAll("button").Single(b => b.TextContent == "Deactivate").Click();
        Assert.DoesNotContain(The<DecisionStore>().Reasons(), r => r.Code == added.Code);
        Assert.Equal((ReasonDesk.Order, "the_customer_pays_in deactivated", Someone.Manager.Login), desk.Events(Someone.Manager).Events.Select(e => (e.Use, e.What, e.By)).First());
        page.Find("[aria-label='Edit Other']").Click();
        Assert.DoesNotContain("Deactivate", page.Markup);
    }

    [Fact]
    public async Task The_API_keeps_the_reasons_and_the_items_left_leavingby_the_same_rules()
    {
        Masters();
        using WebApplicationFactory<Program> api = new WebApplicationFactory<Program>().WithWebHostBuilder(b => b.UseSetting("Qms:Lake", Path.Combine(_root, "lake")).UseSetting("Qms:Overrides", File));
        HttpClient viewer = api.Asking(File, Role.Viewer), planner = api.Asking(File), manager = api.Asking(File, Role.Manager);
        LeftOut leaving = new(["a"], "1", "discontinued");
        Assert.Equal(HttpStatusCode.Forbidden, (await viewer.PostAsJsonAsync("/api/inactive-items", leaving)).StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, (await viewer.PostAsJsonAsync("/api/inactive-items/end", new { Items = new[] { "a" } })).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await planner.PostAsJsonAsync("/api/inactive-items", leaving)).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await planner.PostAsJsonAsync("/api/inactive-items", new { Reason = "discontinued" })).StatusCode);
        Assert.Contains("Discontinued", await viewer.GetStringAsync("/api/inactive-items"));
        Assert.Equal(HttpStatusCode.OK, (await planner.PostAsJsonAsync("/api/inactive-items/end", new { Items = new[] { "a" }, Warehouse = "1" })).StatusCode);
        Assert.Empty(The<InactiveDesk>().Now());

        ReasonTerms terms = new(InputReasons.End, null, "The season is over");
        Assert.Equal(HttpStatusCode.Forbidden, (await planner.PostAsJsonAsync("/api/reasons", terms)).StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, (await planner.DeleteAsync("/api/reasons/end/mistake")).StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, (await planner.GetAsync("/api/reasons/events")).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await manager.PostAsJsonAsync("/api/reasons", terms)).StatusCode);
        Assert.Contains((await viewer.GetFromJsonAsync<List<Reason>>("/api/reasons?for=end"))!, r => r.Label == "The season is over");
        Assert.Contains((await viewer.GetFromJsonAsync<List<Reason>>("/api/reasons"))!, r => r.Code == ReasonCodes.Budget); // the orders', as before
        Assert.Equal(HttpStatusCode.BadRequest, (await viewer.GetAsync("/api/reasons?for=nothing")).StatusCode);
        Assert.Equal(HttpStatusCode.NoContent, (await manager.DeleteAsync("/api/reasons/end/mistake")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await manager.DeleteAsync("/api/reasons/end/other")).StatusCode);
    }
}
