using System.Security.Claims;
using QMS.Core.Accounts;
using QMS.Core.Runs;
using QMS.Core.Scenarios;

namespace QMS.Api;

/// <summary>The day to plan as of.</summary>
public sealed record RunPost(DateOnly? AsOf);

/// <summary>The run whose draft was looked at (the draft's <c>run.id</c>; null where it has none): another since is not published unseen.</summary>
public sealed record DraftPublish(long? Run);

/// <summary>How many days what the scenario overrides stays in force, and when the run looked at was made (the figures' <c>runAt</c>).</summary>
public sealed record ScenarioPublish(int? Days = null, DateTime? RunAt = null);

/// <summary>
/// The import, the planning run and its draft, and the scenarios' runs (<see cref="RunDesk"/>). The long ones are begun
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
                { Held: true } => Refused($"The plan of {done.Day:yyyy-MM-dd} is on hold because its order history may be incomplete. Approval is required under Plan release."),
                _ => Results.Ok(new { done.Day, done.Moved, done.Requests, done.Overrides, done.Priorities, done.Forecasts }),
            };
        }).Takes(Right.Publish);
        app.MapDelete("/api/scenarios/{id:long}", (long id, RunDesk desk, ScenarioStore store, ClaimsPrincipal user) => Missing(id, store) ?? Refused(desk.DiscardScenario(TokenSignIn.Of(user), id))).Takes(Right.Scenarios);
    }

    private static IResult? Missing(long id, ScenarioStore store) => store.Find($"{id}") == null ? Results.Problem($"Scenario {id} does not exist.", statusCode: 404) : null;

    private static IResult Begun((LakeJob? Started, string? Refusal) begun) => begun.Started is LakeJob job ? Results.Accepted($"/api/jobs/{job.Id}", job) : Refused(begun.Refusal);

    private static IResult Refused(string? why) => why == null ? Results.NoContent() : Results.Problem(why, statusCode: 409);
}
