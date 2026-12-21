using System.Security.Claims;
using QMS.Core.Accounts;
using QMS.Core.Runs;
using QMS.Core.Scenarios;

namespace QMS.Api;

/// <summary>The day to plan as of.</summary>
public sealed record RunPost(DateOnly? AsOf);

/// <summary>The analysis (<see cref="QMS.Core.Demand.BacktestStudy.Kinds"/>), how many cutoff dates, and the last of them, a Sunday; left out, as many and as late as usual.</summary>
public sealed record BacktestPost(string? Analysis, int? Cutoffs = null, DateOnly? LastCutoff = null);

public sealed record SuggestionPost(long? Scenario, string? Item, string? Warehouse, DateOnly? Day = null);

/// <summary>The limits to change (<see cref="DataLimits"/>); those left out stay.</summary>
public sealed record LimitsPost(double? HistoryLoss = null, double? OtherLoss = null, int? StaleDays = null);

/// <summary>The run whose draft was looked at (the draft's <c>run.id</c>; null where it has none): another since is not published unseen.</summary>
public sealed record DraftPublish(long? Run);

/// <summary>How many days what the scenario overrides stays in force, and when the run looked at was made (the figures' <c>runAt</c>).</summary>
public sealed record ScenarioPublish(int? Days = null, DateTime? RunAt = null);

/// <summary>
/// The import, the planning run and its draft, the scenarios' runs (<see cref="RunDesk"/>) and the backtests (<see cref="BacktestDesk"/>). The long ones are begun
/// (202, the job to follow at <c>/api/jobs/{id}</c>) and go on in the background; what cannot be done now is a 409 that says why.
/// </summary>
internal static class RunRoutes
{
    public static void Map(WebApplication app)
    {
        // GET /api/jobs[?most=20]: the newest first; the one running has no endedAt.
        app.MapGet("/api/jobs", (int? most, RunDesk desk) => Results.Ok(desk.Recent(Math.Clamp(most ?? 20, 1, 500))));
        app.MapGet("/api/jobs/{id:long}", (long id, RunDesk desk) => desk.Find(id) is LakeJob job ? Results.Ok(job) : Results.Problem($"Job {id} does not exist.", statusCode: 404));
        // The database is the one the server's settings name: none is sent or chosen.
        app.MapPost("/api/imports", (RunDesk desk, ClaimsPrincipal user) => Begun(desk.Import(TokenSignIn.Of(user)))).Takes(Right.Import);
        app.MapPost("/api/runs", (RunPost post, RunDesk desk, ClaimsPrincipal user) =>
            post.AsOf is DateOnly day ? Begun(desk.Run(TokenSignIn.Of(user), day)) : Results.Problem("The field 'asOf' (yyyy-MM-dd) is required.", statusCode: 400)).Takes(Right.Run);
        // What was found is for everyone; a run is a job like the others, its result there once the job is over (?job= its id).
        app.MapGet("/api/backtests", (long? job, BacktestDesk desk) => Results.Ok(desk.List().Where(b => job == null || b.Job == job)));
        app.MapGet("/api/backtests/{id:long}", (long id, BacktestDesk desk) => desk.Find(id) is BacktestResult found ? Results.Ok(found) : Results.Problem($"Backtest {id} does not exist.", statusCode: 404));
        app.MapPost("/api/backtests", (BacktestPost post, BacktestDesk desk, ClaimsPrincipal user) =>
            post.Analysis is string analysis && QMS.Core.Demand.BacktestStudy.Kinds.Contains(analysis)
                ? Begun(desk.Run(TokenSignIn.Of(user), analysis, post.Cutoffs, post.LastCutoff))
                : Results.Problem($"The field 'analysis' is required: {string.Join(", ", QMS.Core.Demand.BacktestStudy.Kinds)}.", statusCode: 400)).Takes(Right.Backtest);
        // The safety stock's calibration: the factors in force, those a backtest of the policies offers put in force, or ended.
        app.MapGet("/api/calibration", (BacktestDesk desk) =>
        {
            var (set, stale) = desk.Calibration();
            return Results.Ok(new { set, stale });
        });
        app.MapPost("/api/backtests/{id:long}/adopt", (long id, BacktestDesk desk, ClaimsPrincipal user) =>
            desk.Adopt(TokenSignIn.Of(user), id) is string why ? Results.Problem(why, statusCode: 409) : Results.Ok(desk.Calibration().Set)).Takes(Right.Calibration);
        // The safety stock suggestions of a published plan, and one put into a scenario (a floor or a target service level).
        app.MapGet("/api/safety-suggestions", (DateOnly? day, SafetySuggestions desk, RunDesk runs) =>
            (day ?? runs.PublishedDay()) is DateOnly d && desk.Of(d) is SuggestionBook book ? Results.Ok(book) : Results.Problem("No published plan with a safety stock exists for that day.", statusCode: 404));
        app.MapPost("/api/safety-suggestions/accept", (SuggestionPost post, SafetySuggestions desk, RunDesk runs, ClaimsPrincipal user) =>
            post.Scenario is not long scenario || post.Item is not string item || post.Warehouse is not string warehouse
                ? Results.Problem("The fields 'scenario', 'item' and 'warehouse' are required.", statusCode: 400)
                : (post.Day ?? runs.PublishedDay()) is not DateOnly d ? Results.Problem("No plan has been published yet.", statusCode: 404)
                : desk.Accept(TokenSignIn.Of(user), scenario, d, item, warehouse) is string why ? Results.Problem(why, statusCode: 409) : Results.Ok()).Takes(Right.Scenarios);
        app.MapPost("/api/calibration/end", (BacktestDesk desk, ClaimsPrincipal user) =>
            desk.EndCalibration(TokenSignIn.Of(user)) is string why ? Results.Problem(why, statusCode: 409) : Results.Ok()).Takes(Right.Calibration);
        // What was imported, held against its source, the import before and the business's own totals.
        app.MapGet("/api/data-summary", (DataSummaryDesk desk) => Results.Ok(desk.Open()));
        // From where it marks what it finds: in per cent of the records of the import before, and in days. One left out stays.
        app.MapPut("/api/data-summary/limits", (LimitsPost post, DataSummaryDesk desk, ClaimsPrincipal user) =>
        {
            DataLimits now = desk.Limits().Now;
            return desk.SetLimits(TokenSignIn.Of(user), new(post.HistoryLoss ?? now.HistoryLoss, post.OtherLoss ?? now.OtherLoss, post.StaleDays ?? now.StaleDays)) is string why
                ? Results.Problem(why, statusCode: 400) : Results.Ok(desk.Limits().Now);
        }).Takes(Right.DataLimits);
        // An item by its number (a query: numbers hold slashes), everything the published plan knew of it and how its order was come by.
        app.MapGet("/api/items", (string? search, QMS.Core.Decisions.ItemDesk desk) =>
            search?.Trim().Length >= 2 ? Results.Ok(desk.Search(search)) : Results.Problem("The parameter 'search' needs at least two characters.", statusCode: 400));
        app.MapGet("/api/item", (string? number, string? warehouse, QMS.Core.Decisions.ItemDesk desk) =>
            number == null ? Results.Problem("The parameter 'number' is required.", statusCode: 400)
                : desk.Open(number, warehouse) is QMS.Core.Decisions.ItemBook book ? Results.Ok(book) : Results.Problem($"Item {number} does not exist, or no plan has been published yet.", statusCode: 404));
        // The parameters of the published plan beside the settings', and what containers and trucks are loaded by: to read, not to change.
        app.MapGet("/api/parameters", (ParameterDesk desk) => Results.Ok(desk.Open()));
        app.MapGet("/api/parameters/loading", (ParameterDesk desk) => Results.Ok(desk.Loading()));
        // The plan in force: its figures, and who published it when.
        app.MapGet("/api/published-plan", (RunDesk desk) => desk.Published() is PublishedPlan plan ? Results.Ok(plan) : Results.Problem("No plan has been published yet.", statusCode: 404));
        app.MapGet("/api/draft", (RunDesk desk) => desk.Review() is DraftReview review ? Results.Ok(review) : Results.Problem("No draft is awaiting publication.", statusCode: 404));
        app.MapPost("/api/draft/publish", (DraftPublish post, RunDesk desk, ClaimsPrincipal user) =>
        {
            (DateOnly? day, string? refusal) = desk.PublishDraft(TokenSignIn.Of(user), post.Run);
            return day != null ? Results.Ok(new { Day = day }) : Refused(refusal);
        }).Takes(Right.Publish);
        app.MapDelete("/api/draft", (RunDesk desk, ClaimsPrincipal user) => Refused(desk.DiscardDraft(TokenSignIn.Of(user)))).Takes(Right.Run);

        app.MapPost("/api/scenarios/{id:long}/run", (long id, RunDesk desk, ScenarioStore store, ClaimsPrincipal user) => Missing(id, store) ?? Begun(desk.RunScenario(TokenSignIn.Of(user), id))).Takes(Right.Scenarios);
        app.MapPost("/api/scenarios/{id:long}/publish", (long id, ScenarioPublish post, RunDesk desk, ScenarioStore store, ClaimsPrincipal user) =>
        {
            if (Missing(id, store) is IResult none) return none;
            (ScenarioPublication? done, string? refusal) = desk.PublishScenario(TokenSignIn.Of(user), id, post.Days ?? ProductionOverrides.DefaultDays, post.RunAt);
            return done switch
            {
                null => Refused(refusal),
                { Held: true } => Refused($"The plan of {done.Day:yyyy-MM-dd} is on hold because its order history may be incomplete. Approval is required under Flagged plans."),
                _ => Results.Ok(new { done.Day, done.Moved, done.Requests, done.Overrides, done.Priorities, done.Forecasts }),
            };
        }).Takes(Right.Publish);
        app.MapDelete("/api/scenarios/{id:long}", (long id, RunDesk desk, ScenarioStore store, ClaimsPrincipal user) => Missing(id, store) ?? Refused(desk.DiscardScenario(TokenSignIn.Of(user), id))).Takes(Right.Scenarios);
    }

    private static IResult? Missing(long id, ScenarioStore store) => store.Find($"{id}") == null ? Results.Problem($"Scenario {id} does not exist.", statusCode: 404) : null;

    private static IResult Begun((LakeJob? Started, string? Refusal) begun) => begun.Started is LakeJob job ? Results.Accepted($"/api/jobs/{job.Id}", job) : Refused(begun.Refusal);

    private static IResult Refused(string? why) => why == null ? Results.NoContent() : Results.Problem(why, statusCode: 409);
}
