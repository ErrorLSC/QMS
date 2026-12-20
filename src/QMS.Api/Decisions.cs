using System.Security.Claims;
using Polars.CSharp;
using QMS.Core.Decisions;

namespace QMS.Api;

/// <summary>A decision as a client posts it: the line, the quantity decided and why. The quantity recommended is the plan's.</summary>
public sealed record DecisionPost(
    DateOnly Day, string ItemNum, string Warehouse, string VendorCode, string TransportMode, long DecidedQty, string? ReasonCode = null, string? Note = null);

/// <summary>The planners' worklist and their decisions on it (<see cref="Worklist"/>).</summary>
public static class Decisions
{
    /// <summary>
    /// The plan part of a worklist's ETag, <c>"{snapshot}-{yyyyMMdd}"</c>; the whole ETag adds <c>+{newest decision}</c>, so
    /// that a decision anyone makes sends the list again, while If-Match on a decision compares the plan alone.
    /// </summary>
    private static string PlanTag(long version, DateOnly day) => $"{version}-{day:yyyyMMdd}";

    /// <summary>
    /// GET /api/worklist?day=yyyy-MM-dd[&amp;replaced=true]: the day's published plan lines with their current decisions, as an Arrow stream
    /// (404 where the day is not published). With replaced=true, SmartMRP's lines by sea the consolidation replaced, each saying
    /// by what, instead: not to be decided on.
    /// </summary>
    public static IResult Worklist(DateOnly day, bool? replaced, Worklist worklist, DecisionStore store, HttpRequest request)
    {
        if (worklist.Version(day) is not long version) return Results.Problem($"No plan of {day:yyyy-MM-dd} is published.", statusCode: 404);
        string etag = $"\"{PlanTag(version, day)}+{(replaced == true ? "replaced" : store.Latest(day))}\"";
        if (ArrowResult.NotModified(request, etag)) return Results.StatusCode(StatusCodes.Status304NotModified);
        DataFrame? lines = replaced == true ? worklist.Replaced(day) : worklist.Of(day);
        return lines == null ? Results.Problem($"No plan of {day:yyyy-MM-dd} is published.", statusCode: 404) : new ArrowResult(lines, etag);
    }

    /// <summary>
    /// GET /api/decisions?day=yyyy-MM-dd[&amp;history=true]: the current decision on each line of the day's plan (every
    /// decision made with history), as an Arrow stream.
    /// </summary>
    public static IResult List(DateOnly day, bool? history, DecisionStore store) => new ArrowResult(store.Decisions(day, history == true));

    /// <summary>GET /api/reasons[?retired=true]: the reasons a decision may give, in their order (the retired too, to show old decisions).</summary>
    public static IResult Reasons(bool? retired, DecisionStore store) => Results.Ok(store.Reasons(retired == true));

    /// <summary>
    /// POST /api/decisions: records a decision on a published line, If-Match the worklist's ETag the planner decided on
    /// (428 without it; 409 where the day was published again since; 404 where there is no such line or plan; 400 where a
    /// rule is broken). Decided by whose token it is.
    /// </summary>
    public static IResult Post(DecisionPost post, Worklist worklist, HttpRequest request, ClaimsPrincipal user)
    {
        string? match = request.Headers.IfMatch.ToString();
        if (string.IsNullOrWhiteSpace(match))
            return Results.Problem("Say which plan was decided on: If-Match the worklist's ETag.", statusCode: StatusCodes.Status428PreconditionRequired);
        // JSON leaves a field it was not given null, whatever the record says.
        string[] missing = [.. new (string Name, string? Value)[]
            { ("itemNum", post.ItemNum), ("warehouse", post.Warehouse), ("vendorCode", post.VendorCode), ("transportMode", post.TransportMode) }
            .Where(f => string.IsNullOrWhiteSpace(f.Value)).Select(f => f.Name)];
        if (missing.Length > 0) return Results.Problem($"Name the line in full: {string.Join(", ", missing)} missing.", statusCode: 400);
        if (worklist.Version(post.Day) is not long version)
            return Results.Problem($"No plan of {post.Day:yyyy-MM-dd} is published.", statusCode: 404);
        long? seen = Seen(match, post.Day, version) ? version : -1;

        DecisionRequest decision = new(new(post.Day, post.ItemNum, post.Warehouse, post.VendorCode, post.TransportMode), post.DecidedQty, post.ReasonCode, post.Note);
        DecisionOutcome outcome = worklist.Decide(decision, seen, TokenSignIn.Of(user).Login);
        return outcome.Refusal switch
        {
            null => Results.Created($"/api/decisions?day={post.Day:yyyy-MM-dd}", outcome.Decision),
            DecisionRefusal.Republished => Results.Problem(outcome.Message, statusCode: 409),
            DecisionRefusal.NotPublished or DecisionRefusal.NoSuchLine => Results.Problem(outcome.Message, statusCode: 404),
            _ => Results.Problem(outcome.Message, statusCode: 400),
        };
    }

    /// <summary>Whether an If-Match names the plan version now published (<c>*</c>: whatever it is).</summary>
    private static bool Seen(string match, DateOnly day, long version) =>
        match.Split(',').Select(t => t.Trim().Trim('"')).Any(t => t == "*" || t.Split('+')[0] == PlanTag(version, day));
}
