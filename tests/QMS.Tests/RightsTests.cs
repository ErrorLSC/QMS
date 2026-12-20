using System.Net;
using System.Net.Http.Headers;
using System.Net.Http.Json;
using Bunit;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.DependencyInjection;
using QMS.Core.Accounts;
using QMS.Core.Decisions;
using QMS.Core.Scenarios;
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
        OrderBook none = null!; // refused before it is looked at
        Standing standing = new(1, Standing.Priority, "", "", "", "", "", Friday, Friday, null, null);
        PlanLineKey line = new(Friday, "a", "1", "v", "Air");
        foreach (Person nobody in new[] { Someone.Viewer, Person.Nobody })
            Assert.All(new[]
            {
                scenarios.Create(nobody, "s", null).Refusal, scenarios.Start(nobody, 1), scenarios.Discard(nobody, 1), scenarios.Publish(nobody, 1, 30).Refusal, scenarios.Withdraw(nobody, 1, "r", null),
                scenarios.Set(nobody, 1, (NewForecast)null!), scenarios.Set(nobody, 1, (ScenarioOverlay)null!), scenarios.Remove(nobody, 1, (ScenarioOverlay)null!), scenarios.Remove(nobody, 1, (ForecastEntry)null!),
                scenarios.Remove(nobody, 1, (QMS.Core.Route.RoutePriority)null!), scenarios.End(nobody, standing, Friday, "r", null),
                orders.Decide(nobody, none, []).Message, orders.Order(nobody, none, null!).Message, orders.Drop(nobody, line, "r", null, 1), orders.Settle(nobody, Friday, [], _ => 1), orders.Release(nobody, Friday, []),
                orders.Answer(nobody, new OrderBatch(Friday, [], Approval.Approved, 1, Friday, "yes")), orders.Answer(nobody, new BatchRequest(Friday, [], Approval.Asked, 1, Friday, null), 1),
                The<AccountDesk>().Add(nobody, "x@example.org", "X", Role.Admin, "a long enough one"), The<AccountDesk>().Retire(nobody, "x@example.org"),
            }, r => Assert.Matches("^You (may not|are no longer)", r));
        Assert.Empty(The<ScenarioStore>().List());

        Assert.Null(scenarios.Create(Someone.Planner, "s", null).Refusal);
        Assert.Equal(Someone.Planner.Login, Assert.Single(The<ScenarioStore>().List()).CreatedBy);
        Assert.Contains("takes a manager", scenarios.Publish(Someone.Planner, 1, 30).Refusal);
        Assert.Contains("takes a manager", scenarios.End(Someone.Planner, standing, Friday, "r", null));
        Assert.Contains("takes an admin", The<AccountDesk>().Change(Someone.Manager, "x@example.org", "X", Role.Admin));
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
        Assert.Contains("Your answer, Sam", own.Markup);
        Assert.Empty(own.FindAll("textarea"));
        Assert.False(own.Find("button.primary").HasAttribute("disabled"));
        Assert.Contains("The e-mail to Sam", planner.Markup);
        Assert.True(planner.Find("button.primary").HasAttribute("disabled")); // until it says what they wrote
        Assert.Empty(neither.FindAll("button"));
    }

    [Fact]
    public void An_administrator_makes_accounts_and_gives_passwords_to_be_changed()
    {
        The<AccountStore>().Save(Someone.Admin.Login, Someone.Admin.Name, Role.Admin, "test");
        Assert.Contains("may not keep the accounts", _page.Render<AccountsPage>().Markup);
        _who = Someone.Admin;
        IRenderedComponent<AccountsPage> page = _page.Render<AccountsPage>();
        page.Find("[aria-label='E-mail']").Input("bo@example.org");
        page.Find("[aria-label='Name']").Input("Bo");
        page.Find("[aria-label='Role']").Change("Planner");
        page.Find("[aria-label='First password']").Input("a first long one");
        page.FindAll("form").Last().Submit();
        Assert.Contains("Bo may sign in", page.Markup);
        Account bo = The<AccountStore>().SignIn("bo@example.org", "a first long one").Account!;
        Assert.True(bo is { MustChange: true, Role: Role.Planner });

        page.Find("[aria-label='Change Bo']").Click();
        page.Find("[aria-label='Their role']").Change("Manager");
        page.FindAll("form.entry").First().Submit();
        Assert.Equal(Role.Manager, The<AccountStore>().Find("bo@example.org")!.Role);
        Assert.Contains("cannot retire your own", The<AccountDesk>().Retire(Someone.Admin, Someone.Admin.Login));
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
        Assert.Contains("may approve something", desk.Save(Someone.Admin, terms with { FlightsLimit = null }).Refusal);

        _who = Someone.Viewer;
        Assert.Empty(_page.Render<ApproversPage>().FindAll("form"));
        _who = Someone.Admin;
        _ = The<Session>().Now;
        IRenderedComponent<ApproversPage> page = _page.Render<ApproversPage>();
        page.Find("[aria-label='E-mail']").Input("sam@example.org");
        page.Find("[aria-label='Name']").Input("Sam");
        page.Find("[aria-label='Title']").Input("Director");
        Assert.True(page.Find("button.primary").HasAttribute("disabled")); // they may approve nothing yet
        page.Find("[aria-label='Orders up to']").Input("2000000");
        page.FindAll("form").First().Submit();
        Assert.Equal(new ApproverTerms("sam@example.org", "Sam", "Director", null, 2_000_000), ApproverDesk.Terms(desk.List().Single(a => a.Name == "Sam")));

        page.Find("[aria-label='Change Sam']").Click();
        page.Find("[aria-label='Plans in doubt']").Change(true);
        page.FindAll("form").First().Submit();
        Assert.True(desk.List().Single(a => a.Name == "Sam") is { Releases: true, OrdersLimit: 2_000_000, Flights: false });
        Assert.Null(desk.Save(Someone.Admin, ApproverDesk.Terms(desk.List().Single(a => a.Name == "Sam"))).Refusal); // the same: nothing to keep
        page.Find("[aria-label='Large above']").Input("500000");
        page.FindAll("form").Last().Submit();
        page.Find("[aria-label='Change Sam']").Click();
        page.FindAll("button").Single(b => b.TextContent == "Retire the approver").Click();

        List<ApproverEvent> events = desk.Events(Someone.Admin).Events;
        Assert.Equal(["retired", "an order above 500000 yen of replenishment needs an approval", "changed: Sam, Director, orders to ¥2,000,000, plans in doubt", "added: Sam, Director, orders to ¥2,000,000",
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
}
