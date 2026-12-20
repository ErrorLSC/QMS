using System.Security.Claims;
using QMS.Core.Accounts;
using QMS.Core.Decisions;

namespace QMS.Api;

/// <summary>The yen of replenishment above which an order needs an approval.</summary>
public sealed record ThresholdPost(long? Above);

/// <summary>
/// Who may approve what (<see cref="ApproverDesk"/>): read by every account, changed by an administrator's (403 else; 400
/// where a rule is broken).
/// </summary>
internal static class ApproverRoutes
{
    public static void Map(WebApplication app)
    {
        // What waits for an approval, asked for or not yet.
        app.MapGet("/api/approvals", (ApprovalInbox inbox) => Results.Ok(inbox.List()));
        // GET /api/approvers[?retired=true]
        app.MapGet("/api/approvers", (bool? retired, ApproverDesk desk) => Results.Ok(desk.List(retired == true)));
        app.MapGet("/api/approvers/events", (ApproverDesk desk, ClaimsPrincipal user) => Results.Ok(desk.Events(TokenSignIn.Of(user)).Events)).Takes(Right.Approvers);
        // The terms whole: what is left out, they may not approve.
        app.MapPost("/api/approvers", (ApproverTerms terms, ApproverDesk desk, ClaimsPrincipal user) =>
        {
            (Approver? saved, string? refusal) = desk.Save(TokenSignIn.Of(user), terms);
            return saved != null ? Results.Ok(saved) : Refused(refusal);
        }).Takes(Right.Approvers);
        app.MapDelete("/api/approvers/{email}", (string email, ApproverDesk desk, ClaimsPrincipal user) => Refused(desk.Retire(TokenSignIn.Of(user), email))).Takes(Right.Approvers);
        app.MapGet("/api/approvers/threshold", (ApproverDesk desk) => Results.Ok(new { desk.Above }));
        app.MapPut("/api/approvers/threshold", (ThresholdPost post, ApproverDesk desk, ClaimsPrincipal user) =>
            post.Above is long yen ? Refused(desk.SetAbove(TokenSignIn.Of(user), yen)) : Refused("The field 'above' (yen) is required.")).Takes(Right.Approvers);
    }

    private static IResult Refused(string? why) => why == null ? Results.NoContent() : Results.Problem(why, statusCode: 400);
}
