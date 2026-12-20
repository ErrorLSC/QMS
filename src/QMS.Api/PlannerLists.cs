using System.Security.Claims;
using QMS.Core.Accounts;
using QMS.Core.Decisions;
using QMS.Core.Scenarios;

namespace QMS.Api;

/// <summary>Items as one left out is taken back.</summary>
public sealed record TakenBack(IReadOnlyList<string> Items, string? Warehouse = null);

/// <summary>The lists of reasons (<see cref="ReasonDesk"/>) and the items planning leaves out (<see cref="InactiveDesk"/>): read by every account; changed by a manager's, and a planner's (403 else; 400 where a rule is broken).</summary>
internal static class PlannerLists
{
    public static void Map(WebApplication app)
    {
        // GET /api/reasons[?for=order][&retired=true]
        app.MapGet("/api/reasons", (string? @for, bool? retired, ReasonDesk desk) =>
        {
            string use = @for ?? ReasonDesk.Order;
            return ReasonDesk.Uses.Any(u => u.Use == use) ? Results.Ok(desk.List(use, retired == true)) : Wrong($"Unknown reason category '{use}'. Available: {string.Join(", ", ReasonDesk.Uses.Select(u => u.Use))}.");
        });
        app.MapGet("/api/reasons/events", (ReasonDesk desk, ClaimsPrincipal user) => Results.Ok(desk.Events(TokenSignIn.Of(user)).Events)).Takes(Right.Reasons);
        app.MapPost("/api/reasons", (ReasonTerms terms, ReasonDesk desk, ClaimsPrincipal user) =>
        {
            (Reason? saved, string? refusal) = desk.Save(TokenSignIn.Of(user), terms);
            return saved != null ? Results.Ok(saved) : Wrong(refusal);
        }).Takes(Right.Reasons);
        app.MapDelete("/api/reasons/{use}/{code}", (string use, string code, ReasonDesk desk, ClaimsPrincipal user) =>
            desk.Retire(TokenSignIn.Of(user), use, code) is string refusal ? Wrong(refusal) : Results.NoContent()).Takes(Right.Reasons);

        app.MapGet("/api/inactive-items", (InactiveDesk desk) => Results.Ok(desk.Now().Select(i => new { i.Item.ITEMNUM, i.IDESC, i.Item.Warehouse, i.Item.Reason, i.Item.SetBy, i.Item.SetAt })));
        app.MapPost("/api/inactive-items", (LeftOut items, InactiveDesk desk, ClaimsPrincipal user) => Changed(desk.LeaveOut(TokenSignIn.Of(user), items))).Takes(Right.Items);
        app.MapPost("/api/inactive-items/end", (TakenBack items, InactiveDesk desk, ClaimsPrincipal user) => Changed(desk.TakeBack(TokenSignIn.Of(user), items.Items, items.Warehouse))).Takes(Right.Items);
    }

    private static IResult Changed((int Changed, string? Refusal) done) => done.Refusal == null ? Results.Ok(new { done.Changed }) : Wrong(done.Refusal);

    private static IResult Wrong(string? why) => Results.Problem(why, statusCode: 400);
}
