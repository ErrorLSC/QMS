using System.Net;
using System.Net.Http.Json;
using Bunit;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Accounts;
using QMS.Core.Demand;
using QMS.Core.Runs;
using QMS.Core.Scenarios;
using QMS.Core.Storage;
using QMS.Web.Components.Pages;

namespace QMS.Tests;

/// <summary>The cuts a backtest is made of, and the study of the policies, without a lake.</summary>
public sealed class BacktestStudyTests
{
    [Fact]
    public void The_cuts_have_a_quarter_before_them_and_a_whole_week_after()
    {
        BacktestRange range = BacktestRange.Of(new(2025, 1, 1), new(2025, 7, 18), new(2025, 1, 10)); // a Wednesday; a Friday, its last whole week 7 to 13 July
        Assert.Equal((new DateOnly(2025, 4, 6), new DateOnly(2025, 7, 6)), (range.Earliest, range.Latest)); // 13 weeks and the first, begun, before it
        Assert.Equal((4, 1, 0), (range.CutsTo(range.Latest), range.CutsTo(range.Earliest), range.CutsTo(range.Earliest.AddDays(-7))));
        Assert.Equal(new DateOnly(2025, 7, 13), BacktestRange.Of(new(2025, 1, 1), new(2025, 7, 20), new(2025, 1, 10)).Latest); // data to a Sunday: its week is whole
        Assert.Equal(new DateOnly(2025, 5, 18), BacktestRange.Of(new(2025, 1, 1), new(2025, 7, 18), new(2025, 5, 14)).Earliest); // no route has a lead time before the first delivery
    }

    [Fact]
    public void Cover_is_of_the_items_with_a_safety_stock_alone()
    {
        static BacktestRow Row(string item, double forecast, double actual, double? level, double stock) =>
            new(new(2025, 6, 29), item, "1", "Steady Demand", "Active", 1, forecast, 0, actual, 0, level, stock, actual <= forecast + stock);
        BacktestRow[] rows = [Row("a", 5, 10, 0.8, 5), Row("b", 5, 20, 0.9, 5), Row("c", 100, 1, null, 0)];
        IQueryable<BacktestStudy.CoverRow> query = BacktestStudy.Covers(rows.AsPolarsQueryable());
        Assert.StartsWith("[Query Plan - 100% Native Pushdown]", query.Explain());
        BacktestStudy.CoverRow cover = Assert.Single(query.ToList());
        Assert.Equal((2L, 0.5, 20 / 30.0), (cover.Rows, cover.Covered, cover.Supply));
        Assert.Equal(0.85, cover.Target, 9);
        Assert.Empty(BacktestStudy.Covers(rows[2..].AsPolarsQueryable()).ToList());
    }

    [Fact]
    public void An_unknown_study_or_too_few_cuts_are_refused()
    {
        Assert.Throws<ArgumentException>(() => BacktestStudy.Of("ml", null!, [new(2025, 6, 29)], default, new(), new()));
        Assert.Throws<ArgumentException>(() => BacktestStudy.Of(BacktestStudy.Safety, null!, [new(2025, 6, 29)], default, new(), new()));
    }
}

/// <summary>The backtest from the desk the pages and the API share: a manager runs it, everyone sees what it found.</summary>
public sealed class BacktestDeskTests(MockEnvironment mock) : IClassFixture<MockEnvironment>, IDisposable
{
    private readonly BunitContext _page = new();
    private Person _who = Someone.Manager;

    private string Lake => Path.Combine(mock.Root, "lake");
    private string File => Path.Combine(mock.Root, "overrides.db");
    private string Settings => Path.Combine(mock.Root, "qms.toml");

    public void Dispose() => _page.Dispose();

    private T The<T>() where T : notnull => _page.Services.GetRequiredService<T>();

    private LakeJob Ended(LakeJob? started)
    {
        Assert.True(SpinWait.SpinUntil(() => The<RunDesk>().Find(started!.Id) is { Running: false }, TimeSpan.FromMinutes(4)), "still running");
        return The<RunDesk>().Find(started!.Id)!;
    }

    [Fact]
    public async Task A_manager_runs_it_and_everyone_sees_what_it_found()
    {
        Assert.True(mock.ExitCode == 0, mock.Output);
        _page.JSInterop.Mode = JSRuntimeMode.Loose;
        Someone.AtDesk(_page.Services, Lake, File, Settings, () => _who);
        BacktestDesk desk = The<BacktestDesk>();
        BacktestRange range = desk.Range()!;

        // Who may, and which cuts.
        foreach (Person other in new[] { Person.Nobody, Someone.Viewer, Someone.Planner }) Assert.NotNull(desk.Run(other, BacktestStudy.Plan).Refusal);
        Assert.Contains("Required role: Manager", desk.Run(Someone.Planner, BacktestStudy.Plan).Refusal);
        string? Refused(string analysis, int? cutoffs, DateOnly? last) => desk.Run(Someone.Manager, analysis, cutoffs, last).Refusal;
        Assert.Contains("does not exist", Refused("ml", null, null));
        Assert.Contains("must be a Sunday", Refused(BacktestStudy.Plan, 1, range.Latest.AddDays(-1)));
        Assert.Contains("cannot be later than", Refused(BacktestStudy.Plan, 1, range.Latest.AddDays(7)));
        Assert.Contains("between 1 and 26", Refused(BacktestStudy.Plan, 0, null));
        Assert.Contains("between 2 and 26", Refused(BacktestStudy.Safety, 1, null));
        Assert.Contains("allows 1 cutoff date up to", Refused(BacktestStudy.Plan, 2, range.Earliest));
        Assert.Contains("allows 0 cutoff dates", Refused(BacktestStudy.Plan, null, range.Earliest.AddDays(-7)));
        Assert.Empty(desk.List());

        // Not beside another job, nor another beside it; and the lake stays as it is.
        LakeJobs elsewhere = new(Lake, File);
        using (elsewhere.Begin(LakeJobs.Upkeep, "maintain", "bo")) Assert.Contains("is currently running", Refused(BacktestStudy.Plan, 1, null));
        PlanLake lake = The<PlanLake>();
        Dictionary<string, (long?, long?)> Snapshots() => ScenarioLake.Tables.ToDictionary(t => t, t => (lake.SnapshotOf(t, PlanLake.Main), lake.SnapshotOf(t, PlanLake.Draft)));
        Dictionary<string, (long?, long?)> before = Snapshots();

        // From the page: a planner sees no button, a manager starts it, and what it found is shown when it is over.
        _who = Someone.Planner;
        IRenderedComponent<BacktestPage> planner = _page.Render<BacktestPage>();
        planner.WaitForAssertion(() => Assert.Contains("requires the Manager role", planner.Markup));
        Assert.Contains("No backtest has been run yet", planner.Markup);
        _who = Someone.Manager;
        _ = The<QMS.Web.Session>().Now;
        IRenderedComponent<BacktestPage> page = _page.Render<BacktestPage>();
        page.WaitForAssertion(() => Assert.Equal($"{range.Latest:yyyy-MM-dd}", page.Find("[aria-label='Last cutoff date']").GetAttribute("value")));
        DateOnly last = range.Latest.AddDays(-84); // late enough for few lead times to end beyond the data
        page.Find("[aria-label='Last cutoff date']").Change($"{last:yyyy-MM-dd}");
        page.Find("[aria-label='Cutoff dates']").Change("2");
        page.Find("form").Submit();
        page.WaitForAssertion(() => Assert.True(The<RunDesk>().Last(LakeJobs.Backtest) != null || page.FindAll("[role=alert]").Count > 0), TimeSpan.FromSeconds(30));
        Assert.Empty(page.FindAll("[role=alert]"));
        LakeJob job = The<RunDesk>().Last(LakeJobs.Backtest)!;
        Assert.Throws<LakeBusyException>(() => elsewhere.Begin(LakeJobs.Plan, "x", "bo"));
        LakeJob ended = Ended(job);
        Assert.True(ended.Done, ended.Failure);
        Assert.Equal((2, 2), (ended.Step, ended.Of));
        page.WaitForAssertion(() => Assert.Contains("Items evaluated", page.Markup), TimeSpan.FromSeconds(30));
        planner.WaitForAssertion(() => Assert.Contains("Items evaluated", planner.Markup), TimeSpan.FromSeconds(30));
        Assert.Equal(before, Snapshots());

        // Kept as it was found.
        BacktestRun run = Assert.Single(desk.List());
        Assert.Equal((job.Id, BacktestStudy.Plan, last.AddDays(-28), last, 2, range.DataDay, Someone.Manager.Login), (run.Job, run.Analysis, run.FirstCutoff, run.LastCutoff, run.Cutoffs, run.DataDay, run.By));
        BacktestResult found = desk.Find(run.Id)!;
        BacktestPart part = Assert.Single(found.Report.Parts);
        BacktestSummary all = part.Types.Single(t => t.Group == "All");
        Assert.Equal([last.AddDays(-28), last], part.Cuts.Select(c => c.Cut));
        Assert.Equal(all.Rows, part.Cuts.Sum(c => c.Rows));
        Assert.Equal(all.Rows, part.Types.Where(t => t.Group != "All").Sum(t => t.Rows));
        Assert.Equal(all.Actual, part.Cuts.Sum(c => c.Actual), 6);
        Assert.Equal("requested", found.Basis.DemandDate);

        // The others through the API, seen by a viewer.
        using WebApplicationFactory<Program> api = new WebApplicationFactory<Program>().WithWebHostBuilder(b => b.UseSetting("Qms:Lake", Lake).UseSetting("Qms:Overrides", File).UseSetting("Qms:Settings", Settings));
        HttpClient viewer = api.Asking(File, Role.Viewer), manager = api.Asking(File, Role.Manager);
        Assert.Equal(HttpStatusCode.Forbidden, (await viewer.PostAsJsonAsync("/api/backtests", new { Analysis = "plan" })).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await manager.PostAsJsonAsync("/api/backtests", new { Analysis = "ml" })).StatusCode);
        Assert.Equal(HttpStatusCode.Conflict, (await manager.PostAsJsonAsync("/api/backtests", new { Analysis = "plan", Cutoffs = 99 })).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await viewer.GetAsync("/api/backtests/999")).StatusCode);
        async Task<BacktestResult> Made(string analysis)
        {
            HttpResponseMessage begun = await manager.PostAsJsonAsync("/api/backtests", new { Analysis = analysis, Cutoffs = 2, LastCutoff = last });
            Assert.True(begun.StatusCode == HttpStatusCode.Accepted, await begun.Content.ReadAsStringAsync());
            LakeJob done = Ended(await begun.Content.ReadFromJsonAsync<LakeJob>());
            Assert.True(done.Done, done.Failure);
            BacktestRun made = Assert.Single((await viewer.GetFromJsonAsync<List<BacktestRun>>($"/api/backtests?job={done.Id}"))!);
            return (await viewer.GetFromJsonAsync<BacktestResult>($"/api/backtests/{made.Id}"))!;
        }
        BacktestResult consumption = await Made("consumption");
        // Before consumption: the plan's own, but for the last digit of sums made in parallel.
        Assert.All(part.Types.Zip(consumption.Report.Parts[0].Types, (a, b) => (A: a, B: b)), x =>
        {
            Assert.Equal((x.A.Group, x.A.Rows, x.A.Stocked), (x.B.Group, x.B.Rows, x.B.Stocked));
            Assert.Equal(x.A.Wape ?? 0, x.B.Wape ?? 0, 9);
            Assert.Equal(x.A.Coverage ?? 0, x.B.Coverage ?? 0, 9);
        });
        Assert.Equal(all.Rows, consumption.Report.Parts[1].Types.Single(t => t.Group == "All").Rows);
        BacktestResult safety = await Made("safety");
        Assert.Equal(last, safety.Report.Safety!.Split);
        SafetyPolicy now = Assert.Single(safety.Report.Safety.Policies, p => p.Name == BacktestStudy.InForce);
        Assert.Equal(part.Cuts[1].Stocked, now.Late.Single(l => l.Group == "All").Rows);
        Assert.Equal(part.Cuts[1].Coverage!.Value, now.Late.Single(l => l.Group == "All").AsIs.Covered!.Value, 9); // the mock's factor is 1: as the plan has it

        // Each kind is drawn, and an earlier one looked at again.
        page.WaitForAssertion(() => Assert.Contains("Supply required for the same coverage", page.Markup), TimeSpan.FromSeconds(30));
        page.Find("[aria-label='Demand type']").Change("Intermittent Demand");
        page.WaitForAssertion(() => Assert.Equal(safety.Report.Safety.Policies.Count, page.FindAll("[aria-label=Policies] tbody tr").Count));
        page.FindAll("[aria-label=History] tbody tr")[1].QuerySelector("button")!.Click();
        page.WaitForAssertion(() => Assert.Contains("Forecast error before", page.Markup));
        page.FindAll("[aria-label=History] tbody tr")[2].QuerySelector("button")!.Click();
        page.WaitForAssertion(() => Assert.Contains("By target service level", page.Markup));

        // The calibration: the real study offers groups or not; one made to offer a factor is adopted by a manager alone, by the
        // settings it was made with, and ended again (the mock's own plans are made without one).
        Assert.NotNull(safety.Report.Safety.Calibration);
        Assert.Contains("offers no calibration.", desk.Adopt(Someone.Manager, run.Id));
        RunSettings settings = The<RunSettings>();
        BacktestBasis basis = BacktestBasis.Of(settings.Config());
        CalibrationGroup offer = new("Intermittent Demand", "5-8", 40, 40, 40, 0.9, 0.85, 1.2, 1.3, 1.25, 0.9, null);
        BacktestReport made = safety.Report with { Safety = safety.Report.Safety with { Calibration = [offer, offer with { LeadBand = "9+", Withheld = "Fewer than 30 items." }] } };
        long Stored(BacktestBasis with)
        {
            using LakeWork work = elsewhere.Begin(LakeJobs.Upkeep, "made", "bo");
            return The<BacktestStore>().Add(work.Job, BacktestStudy.Safety, [last.AddDays(-28), last], range.DataDay, with, made);
        }
        long offering = Stored(basis), changed = Stored(basis with { DemandDate = "ordered" }), again = Stored(basis);
        Assert.Contains("Required role: Manager", desk.Adopt(Someone.Planner, offering));
        Assert.Contains("settings have changed", desk.Adopt(Someone.Manager, changed));
        Assert.Contains("does not exist", desk.Adopt(Someone.Manager, 999));
        Assert.Contains("No calibration factors are in force", desk.EndCalibration(Someone.Manager));
        IRenderedComponent<BacktestPage> adopting = _page.Render<BacktestPage>(); // stored apart from a job of its own: read anew
        adopting.WaitForAssertion(() => Assert.Equal(6, adopting.FindAll("[aria-label=History] tbody tr").Count));
        await adopting.InvokeAsync(() => adopting.FindAll("[aria-label=History] tbody tr")[2].QuerySelector("button")!.Click()); // the newest but two: the one offering
        adopting.WaitForAssertion(() => Assert.Contains("Calibration by group", adopting.Markup));
        Assert.Contains("No calibration factors are in force", adopting.Markup);
        await adopting.InvokeAsync(() => adopting.Find("button.primary:not([type=submit])").Click());
        adopting.WaitForAssertion(() => Assert.Contains("Intermittent Demand 5-8 weeks ×1.25", adopting.Find("[aria-label='Calibration in force']").TextContent));
        (CalibrationSet? set, bool stale) = desk.Calibration();
        Assert.Equal([new GroupFactor("Intermittent Demand", "5-8", 1.25)], set!.Factors);
        Assert.Equal((offering, false, Someone.Manager.Login), (set.Backtest, stale, set.By));
        Assert.Equal([new GroupFactor("Intermittent Demand", "5-8", 1.25)], settings.Config().SafetyParams.Calibration);
        Assert.Equal(HttpStatusCode.Forbidden, (await viewer.PostAsync($"/api/backtests/{offering}/adopt", null)).StatusCode);
        Assert.Equal(HttpStatusCode.Conflict, (await manager.PostAsync($"/api/backtests/{changed}/adopt", null)).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await manager.PostAsync($"/api/backtests/{again}/adopt", null)).StatusCode);
        Assert.Contains("\"backtest\":" + again, await viewer.GetStringAsync("/api/calibration"));
        Assert.Equal(HttpStatusCode.OK, (await manager.PostAsync("/api/calibration/end", null)).StatusCode);
        Assert.Empty(settings.Config().SafetyParams.Calibration);
        Assert.Equal(HttpStatusCode.Conflict, (await manager.PostAsync("/api/calibration/end", null)).StatusCode);

        // The suggestions of the published plan rest on the latest plan backtest by the settings now: the real one measured each item at
        // two cuts, too few; one made to have measured an item at eight, short at four, suggests a floor, which a planner puts into a scenario.
        SafetySuggestions suggestions = The<SafetySuggestions>();
        DateOnly published = The<RunDesk>().PublishedDay()!.Value;
        SuggestionBook book = suggestions.Of(published)!;
        Assert.Equal((run.Id, (string?)null, 0), (book.Backtest, book.NoEvidence, book.Items.Count));
        Assert.All(found.Report.Parts[0].Items!, i => Assert.True(i.Cuts <= 2));
        using DataFrame kept = lake.Published(SafetyTable.Name, published)!;
        ItemSafety stocked = kept.AsQueryable<ItemSafety>().Where(i => i.RecommendedServiceLevel != null && i.FloorSafetyStock == null).OrderBy(i => i.ITEMNUM).ToList().First();
        BacktestPart measured = found.Report.Parts[0] with { Items = [new(stocked.ITEMNUM, stocked.Warehouse, 8, 4, 0.9, stocked.FinalSafetyStock + 10.2, stocked.FinalSafetyStock)] };
        using (LakeWork work = elsewhere.Begin(LakeJobs.Upkeep, "evidence", "bo"))
            The<BacktestStore>().Add(work.Job, BacktestStudy.Plan, [last.AddDays(-28), last], range.DataDay, BacktestBasis.Of(settings.Config()), found.Report with { Parts = [measured] });
        SafetySuggestion raise = Assert.Single(suggestions.Of(published)!.Items);
        Assert.Equal((stocked.ITEMNUM, SafetySuggestion.Raise, (long)Math.Ceiling(stocked.FinalSafetyStock + 10.2)), (raise.ITEMNUM, raise.Kind, raise.Floor!.Value));
        Scenario target = The<ScenarioStore>().Create("suggested floors", null, Someone.Planner.Login);
        _who = Someone.Planner;
        IRenderedComponent<PlanStock> stock = _page.Render<PlanStock>();
        stock.WaitForAssertion(() => Assert.Contains("Safety stock suggestions", stock.Markup));
        await stock.InvokeAsync(() => stock.FindAll("button").First(b => b.TextContent == "Safety stock suggestions").Click());
        stock.WaitForAssertion(() => Assert.Single(stock.FindAll("[aria-label=Suggestions] tbody tr")));
        await stock.InvokeAsync(() => stock.Find("[aria-label=Scenario]").Change(target.Id.ToString()));
        stock.WaitForAssertion(() => Assert.False(stock.Find("[aria-label=Suggestions] button").HasAttribute("disabled")));
        await stock.InvokeAsync(() => stock.Find("[aria-label=Suggestions] button").Click());
        stock.WaitForAssertion(() => Assert.Contains("No item has a suggestion", stock.Markup));
        ScenarioOverlay accepted = Assert.Single(The<ScenarioStore>().Overlays(target.Id)).Overlay;
        Assert.Equal(("WSAFE", raise.Floor.Value.ToString(), SafetySuggestions.Reason), (accepted.Column, accepted.Value, accepted.ReasonCode));
        Assert.Contains("not covered at 4 of 8", accepted.Note);
        Assert.Contains("\"items\":[]", await viewer.GetStringAsync($"/api/safety-suggestions?day={published:yyyy-MM-dd}"));
        Assert.Equal(HttpStatusCode.Forbidden, (await viewer.PostAsJsonAsync("/api/safety-suggestions/accept", new { Scenario = target.Id, Item = raise.ITEMNUM, Warehouse = raise.Warehouse })).StatusCode);
        Assert.Equal(HttpStatusCode.Conflict, (await manager.PostAsJsonAsync("/api/safety-suggestions/accept", new { Scenario = target.Id, Item = raise.ITEMNUM, Warehouse = raise.Warehouse })).StatusCode);
        _who = Someone.Manager;

        // Data half imported are not judged.
        elsewhere.Begin(LakeJobs.Import, "warehouse.db", "bo").Dispose();
        Assert.Contains("Repeat the import", Refused(BacktestStudy.Plan, 1, null));
    }
}
