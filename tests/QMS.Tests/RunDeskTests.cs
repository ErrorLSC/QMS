using System.Net;
using System.Net.Http.Json;
using Bunit;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Polars.CSharp;
using QMS.Core.Accounts;
using QMS.Core.Decisions;
using QMS.Core.Demand;
using QMS.Core.Runs;
using QMS.Core.Scenarios;
using QMS.Core.Storage;
using QMS.Mock;
using QMS.Web;
using QMS.Web.Components;
using QMS.Web.Components.Pages;

namespace QMS.Tests;

/// <summary>Who writes the lake takes turns, and each turn is recorded, whatever becomes of it.</summary>
public sealed class LakeJobsTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("qms-jobs-").FullName;

    private LakeJobs Jobs() => new(Path.Combine(_root, "lake"), Path.Combine(_root, "overrides.db")); // as another process would have its own

    public void Dispose() => PageWaits.DeleteFolder(_root);

    [Fact]
    public void One_at_a_time_and_everyone_sees_how_far_it_is()
    {
        LakeJobs here = Jobs(), there = Jobs();
        Assert.Null(there.Current());
        using (LakeWork work = here.Begin(LakeJobs.Plan, "2025-07-18", "sam@example.org", new(2025, 7, 18)))
        {
            work.Step(3, 9, "leadtime");
            Assert.True(there.Current() is { Step: 3, Of: 9, Doing: "leadtime", Day: { Day: 18 }, By: "sam@example.org", Running: true });
            Assert.Contains("Planning run 2025-07-18 is currently running (started by sam@example.org)", Assert.Throws<LakeBusyException>(() => there.Begin(LakeJobs.Import, "x", "bo")).Message);
            work.End(null, "27 tables calculated.");
        }
        Assert.Null(there.Current());
        Assert.True(there.Last(LakeJobs.Plan) is { Done: true, Result: "27 tables calculated." });
        Assert.Throws<InvalidDataException>(() => there.Do<int>(LakeJobs.Import, "x", "bo", _ => throw new InvalidDataException("no such table")));
        Assert.Equal("no such table", here.Last(LakeJobs.Import)!.Failure);
        Assert.Equal(1, here.Do(LakeJobs.Upkeep, "maintain", "bo", _ => 1)); // the turn is given back all the same
    }

    [Fact]
    public void A_job_whose_process_is_gone_is_interrupted_and_keeps_nobody_waiting()
    {
        LakeJobs jobs = Jobs();
        jobs.Begin(LakeJobs.Import, "x", "bo").Dispose(); // its lock gone, its end never recorded: as a process killed leaves it
        Assert.Null(jobs.Current());
        Assert.True(jobs.Last(LakeJobs.Import) is { Interrupted: true, Running: false });
        jobs.Begin(LakeJobs.Import, "x", "bo").Dispose();
        using LakeWork next = jobs.Begin(LakeJobs.Plan, "y", "bo");
        Assert.Equal([true, false, false], jobs.List().Select(j => j.Running));
    }

    [Fact]
    public void Without_a_planners_file_turns_are_taken_all_the_same()
    {
        LakeJobs jobs = new(Path.Combine(_root, "bare"), null);
        using LakeWork work = jobs.Begin(LakeJobs.Plan, "", "bo");
        work.End();
        Assert.Throws<LakeBusyException>(() => jobs.Begin(LakeJobs.Plan, "", "bo"));
        Assert.Empty(jobs.List());
    }
}

/// <summary>Import, run and publish from the desk the pages and the API share, on an environment the command made.</summary>
public sealed class RunDeskTests(MockEnvironment mock) : IClassFixture<MockEnvironment>, IDisposable
{
    private static readonly DateOnly Day = MockSettings.Default.AsOf;

    private readonly BunitContext _page = new();
    private Person _who = Someone.Admin;

    private string Lake => Path.Combine(mock.Root, "lake");
    private string File => Path.Combine(mock.Root, "overrides.db");
    private string Settings => Path.Combine(mock.Root, "qms.toml");

    public void Dispose() => _page.Dispose();

    private T The<T>() where T : notnull => _page.Services.GetRequiredService<T>();

    private void AtDesk()
    {
        Assert.True(mock.ExitCode == 0, mock.Output);
        _page.JSInterop.Mode = JSRuntimeMode.Loose;
        Someone.AtDesk(_page.Services, Lake, File, Settings, () => _who);
    }

    private LakeJob Ended((LakeJob? Started, string? Refusal) begun)
    {
        Assert.Null(begun.Refusal);
        Assert.True(SpinWait.SpinUntil(() => The<RunDesk>().Find(begun.Started!.Id) is { Running: false }, TimeSpan.FromMinutes(4)), "still running");
        return The<RunDesk>().Find(begun.Started!.Id)!;
    }

    [Fact]
    public async Task Imported_run_and_shownit_is_the_plan_the_command_made()
    {
        AtDesk();
        RunDesk desk = The<RunDesk>();
        PlanLake lake = The<PlanLake>();

        // Who may what: an administrator imports, a manager runs, publishes and discards.
        foreach (Person other in new[] { Person.Nobody, Someone.Viewer, Someone.Planner })
            Assert.All(new[] { desk.Import(other).Refusal, desk.Run(other, Day).Refusal, desk.PublishDraft(other, 1).Refusal, desk.DiscardDraft(other) }, Assert.NotNull);
        Assert.Contains("Required role: Admin", desk.Import(Someone.Manager).Refusal);
        Assert.Contains("cannot be earlier", desk.Run(Someone.Manager, Day.AddDays(-1)).Refusal);
        Assert.Contains("cannot be later", desk.Run(Someone.Manager, DateOnly.MaxValue).Refusal);
        Assert.Contains("No draft", desk.PublishDraft(Someone.Manager, null).Refusal);
        // The command's run published its plan itself, as nothing is reviewed there.
        Assert.Equal((Day, Environment.UserName), (desk.Published()!.Day, desk.Published()!.By));
        Assert.True(desk.Last(LakeJobs.Plan) is { Done: true, Day: DateOnly made } && made == Day); // the command's own run is recorded too

        LakeJob imported = Ended(desk.Import(Someone.Admin));
        Assert.True(imported.Done, imported.Failure);
        Assert.Contains("tables imported and verified", imported.Result);

        // Nobody else while it runs, be it another process; and nothing is published by it.
        Dictionary<string, long?> before = ScenarioLake.Tables.ToDictionary(t => t, t => lake.SnapshotOf(t, PlanLake.Main));
        (LakeJob? Started, string? Refusal) run = desk.Run(Someone.Manager, Day);
        Assert.Contains("is currently running", desk.Import(Someone.Admin).Refusal);
        Assert.Throws<LakeBusyException>(() => new LakeJobs(Lake, File).Begin(LakeJobs.Upkeep, "maintain", "bo"));
        Assert.Null(desk.Review());
        Assert.Null(desk.Pending());
        LakeJob planned = Ended(run);
        Assert.True(planned.Done, planned.Failure);
        Assert.All(before, t => Assert.Equal(t.Value, lake.SnapshotOf(t.Key, PlanLake.Main)));

        // The same data as of the same day: the same plan. Two tables are means of sums made in parallel, whose last digit may differ.
        DraftReview review = desk.Review()!;
        Assert.Equal((Day, Day, false), (review.Draft.Day, review.Before!.Value, review.Release.Held));
        Assert.All(review.Tables, t => Assert.Equal((t.Published, 0L, 0L), (t.Draft, t.New, t.Removed)));
        Assert.All(review.Tables.Where(t => t.Table is not ("ITEM_DELIVERY_BEHAVIOR_STATS" or "ITEM_BATCH_PROFILE")), t => Assert.True(t.Changed == 0, $"{t.Table}: {t.Changed} changed"));
        Assert.NotEmpty(review.Figures);
        Assert.All(review.Figures, k => Assert.Equal(k.Main, k.Scenario, 1.0));

        // The page, as a manager sees it.
        _who = Someone.Manager;
        IRenderedComponent<PlanningRun> page = _page.Render<PlanningRun>();
        page.WaitForAssertion(() => Assert.Contains("Publish plan", page.Markup));
        Assert.NotEqual(Someone.Manager.Login, desk.Published()!.By); // a draft is not in force
        IRenderedComponent<ImportData> import = _page.Render<ImportData>();
        import.WaitForAssertion(() => Assert.Contains("Importing data requires the Admin role", import.Markup));
        Assert.DoesNotContain("Import data</button>", import.Markup);
        Assert.Contains("tables imported and verified", import.Markup);
        Assert.Equal($"{Day:yyyy-MM-dd}", page.Find("[aria-label='Planning date']").GetAttribute("value"));

        // Another run since: what was looked at is published no more.
        Assert.Contains("The draft has changed since", desk.PublishDraft(Someone.Manager, planned.Id - 1).Refusal);
        DateOnly? told = null;
        The<PlannerDesk>().Changed += day => told = day;
        page.FindAll("button").Single(b => b.TextContent == "Publish plan").Click();
        page.WaitForAssertion(() => Assert.Contains($"The plan of {Day:yyyy-MM-dd} was published", page.Markup));
        page.WaitForAssertion(() => Assert.Contains("No draft is awaiting publication", page.Markup));
        Assert.Equal(Day, told);
        Assert.Equal(Someone.Manager.Login, desk.Last(LakeJobs.Publish)!.By);
        Assert.NotEqual(before[MrpTable.Name], lake.SnapshotOf(MrpTable.Name, PlanLake.Main));

        PublishedPlan inForce = desk.Published()!;
        Assert.Equal((Day, Someone.Manager.Login, null), (inForce.Day, inForce.By, inForce.Scenario));
        Assert.NotEmpty(inForce.Figures);
        IRenderedComponent<InputOverrides> shown = _page.Render<InputOverrides>();
        shown.WaitForAssertion(() => Assert.Contains($"by {Someone.Manager.Login}.", shown.Find("[aria-label='Published plan']").TextContent));
        Assert.Equal(inForce.Figures.Count, shown.FindAll("[aria-label='Key figures'] tbody tr").Count);

        // The same through the API: run, followed, looked at and discarded.
        using WebApplicationFactory<Program> api = new WebApplicationFactory<Program>().WithWebHostBuilder(b => b.UseSetting("Qms:Lake", Lake).UseSetting("Qms:Overrides", File).UseSetting("Qms:Settings", Settings));
        HttpClient planner = api.Asking(File), manager = api.Asking(File, Role.Manager);
        Assert.Equal(HttpStatusCode.Forbidden, (await planner.PostAsJsonAsync("/api/runs", new { AsOf = Day })).StatusCode);
        Assert.Equal(HttpStatusCode.Forbidden, (await manager.PostAsync("/api/imports", null)).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await manager.PostAsJsonAsync("/api/runs", new { })).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await manager.GetAsync("/api/draft")).StatusCode);
        HttpResponseMessage begun = await manager.PostAsJsonAsync("/api/runs", new { AsOf = Day });
        Assert.Equal(HttpStatusCode.Accepted, begun.StatusCode);
        LakeJob job = (await begun.Content.ReadFromJsonAsync<LakeJob>())!;
        Assert.Equal($"/api/jobs/{job.Id}", begun.Headers.Location!.ToString());
        Assert.Equal(HttpStatusCode.Conflict, (await manager.PostAsJsonAsync("/api/runs", new { AsOf = Day })).StatusCode);
        Assert.Equal(job.Id, desk.Current()!.Id); // seen from the pages' process
        Assert.True(Ended((job, null)).Done);
        Assert.Equal(HttpStatusCode.OK, (await planner.GetAsync("/api/draft")).StatusCode);
        Assert.Equal(HttpStatusCode.Conflict, (await manager.PostAsJsonAsync("/api/draft/publish", new { Run = job.Id - 1 })).StatusCode);
        Assert.Equal(HttpStatusCode.NoContent, (await manager.DeleteAsync("/api/draft")).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await manager.GetAsync("/api/draft")).StatusCode);

        // A scenario, run and published by the API.
        long id = The<ScenarioStore>().Create("as it is", null, "test").Id;
        Assert.Equal(HttpStatusCode.NotFound, (await planner.PostAsync("/api/scenarios/999/run", null)).StatusCode);
        HttpResponseMessage tried = await planner.PostAsync($"/api/scenarios/{id}/run", null);
        Assert.Equal(HttpStatusCode.Accepted, tried.StatusCode);
        LakeJob scenario = Ended(((await tried.Content.ReadFromJsonAsync<LakeJob>())!, null));
        Assert.True(scenario.Done, scenario.Failure);
        Assert.Equal(HttpStatusCode.Forbidden, (await planner.PostAsJsonAsync($"/api/scenarios/{id}/publish", new { })).StatusCode);
        HttpResponseMessage published = await manager.PostAsJsonAsync($"/api/scenarios/{id}/publish", new { });
        Assert.True(published.StatusCode == HttpStatusCode.OK, await published.Content.ReadAsStringAsync());
        Assert.Equal(ScenarioStore.PublishedState, The<ScenarioStore>().Find($"{id}")!.State);
        PublishedPlan scenarios = (await planner.GetFromJsonAsync<PublishedPlan>("/api/published-plan"))!;
        Assert.Equal((Day, Someone.Manager.Login, "as it is"), (scenarios.Day, scenarios.By, scenarios.Scenario));
        Assert.Equal(HttpStatusCode.Conflict, (await planner.PostAsync($"/api/scenarios/{id}/run", null)).StatusCode);

        // A run that died halfway leaves a draft that is no plan: not shown, not published, and run again or discarded.
        lake.WriteDraft(MrpTable.Name, lake.ReadDay(MrpTable.Name, Day, PlanLake.Main).Slice(0, 1), Day);
        LakeJobs jobs = The<LakeJobs>();
        long dead;
        using (LakeWork half = jobs.Begin(LakeJobs.Plan, $"{Day:yyyy-MM-dd}", "bo", Day)) dead = half.Job.Id;
        Assert.True(desk.Draft() is { Broken: true });
        Assert.Null(desk.Review());
        Assert.Contains("did not complete", desk.PublishDraft(Someone.Manager, dead).Refusal);
        IRenderedComponent<PlanningRun> broken = _page.Render<PlanningRun>();
        broken.WaitForAssertion(() => Assert.Contains("The draft is incomplete", broken.Markup));
        Assert.Contains(LakeJobs.Interruption, broken.Markup);
        Assert.Null(desk.DiscardDraft(Someone.Manager));
        Assert.Null(desk.Draft());

        // An import that died halfway is repeated before anything is planned on it.
        jobs.Begin(LakeJobs.Import, "warehouse.db", "bo").Dispose();
        Assert.Contains("Repeat the import", desk.Run(Someone.Manager, Day).Refusal);

        // One that lost seven order lines in ten: its plan is held, shown so, and published by nobody.
        using (Microsoft.Data.Sqlite.SqliteConnection lost = new($"Data Source={Path.Combine(mock.Root, MockDatabase.Database)};Pooling=False"))
        {
            lost.Open();
            OverridesFile.Execute(lost, "DELETE FROM DEMANDHISTORY_RAW WHERE (rowid * 2654435761) % 10 < 7");
        }
        Assert.True(Ended(desk.Import(Someone.Admin)).Done);
        LakeJob doubtful = Ended(desk.Run(Someone.Manager, Day));
        Assert.True(doubtful.Done, doubtful.Failure);
        Dictionary<string, long?> kept = ScenarioLake.Tables.ToDictionary(t => t, t => lake.SnapshotOf(t, PlanLake.Main));
        Assert.True(desk.Review()!.Release.Held);
        Assert.Contains("is on hold", desk.PublishDraft(Someone.Manager, doubtful.Id).Refusal);
        Assert.Equal(kept, ScenarioLake.Tables.ToDictionary(t => t, t => lake.SnapshotOf(t, PlanLake.Main)));
        IRenderedComponent<PlanningRun> held = _page.Render<PlanningRun>();
        held.WaitForAssertion(() => Assert.Contains("The plan is on hold", held.Markup));
        Assert.True(held.FindAll("button").Single(b => b.TextContent == "Publish plan").HasAttribute("disabled"));
    }
}
