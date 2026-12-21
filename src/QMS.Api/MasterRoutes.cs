using System.Security.Claims;
using Polars.CSharp;
using QMS.Core.Accounts;
using QMS.Core.Decisions;
using QMS.Core.Route;
using QMS.Core.Scenarios;
using QMS.Core.Storage;

namespace QMS.Api;

/// <summary>A cause's words; an action left out keeps its own.</summary>
public sealed record CausePut(string? Label, string? Action = null);

/// <summary>A customer type's rank (1 served first); left out to take the rank away.</summary>
public sealed record CustomerTypePost(string? CustomerType, long? Rank = null, string? Note = null);

/// <summary>The routes whose priority ends.</summary>
public sealed record PriorityEnd(string? ItemNum = null, string? Warehouse = null, string? VendorCode = null, string? TransportMode = null);

/// <summary>The plan whose decided lines are told to the buyers; the decisions looked at (<c>decisionId</c>), so that no other is sent unseen.</summary>
public sealed record ExportPost(DateOnly? Day, bool All = false, long[]? Seen = null);

/// <summary>Why a change request is withdrawn: a reason of the list, a note, or both.</summary>
public sealed record WithdrawPost(string? Reason = null, string? Note = null);

/// <summary>
/// The exceptions' words, the standing route priorities, the bins, the orders for the buyers and the changes asked of the
/// ERP: read by every account, changed by whose role may (403 else; 400 where a rule is broken).
/// </summary>
internal static class MasterRoutes
{
    public static void Map(WebApplication app)
    {
        app.MapGet("/api/causes", (CauseDesk desk) => Results.Ok(desk.List()));
        app.MapPut("/api/causes/{code}", (string code, CausePut put, CauseDesk desk, ClaimsPrincipal user) =>
        {
            (CauseLabel? saved, string? refusal) = desk.Save(TokenSignIn.Of(user), code, put.Label, put.Action);
            return saved != null ? Results.Ok(saved) : Wrong(refusal);
        }).Takes(Right.Reasons);
        app.MapGet("/api/causes/events", (CauseDesk desk, ClaimsPrincipal user) => Results.Ok(desk.Events(TokenSignIn.Of(user)).Events)).Takes(Right.Reasons);

        app.MapGet("/api/route-priorities", (PriorityDesk desk) =>
        {
            HashSet<long> hidden = desk.Hidden();
            return Results.Ok(new { Erp = desk.FedIn(), Kept = desk.List().Select(k => new { k.Id, k.Priority.Priority, k.Priority.ITEMNUM, k.Priority.Warehouse, k.Priority.VendorCode, k.Priority.TransportMode, k.Note, k.SetBy, k.SetAt, Effective = !hidden.Contains(k.Id) }) });
        });
        app.MapPost("/api/route-priorities", (PriorityTerms terms, PriorityDesk desk, ClaimsPrincipal user) => Done(desk.Set(TokenSignIn.Of(user), terms))).Takes(Right.Priorities);
        app.MapPost("/api/route-priorities/end", (PriorityEnd end, PriorityDesk desk, ClaimsPrincipal user) =>
            Done(desk.Remove(TokenSignIn.Of(user), end.ItemNum, end.Warehouse, end.VendorCode, end.TransportMode))).Takes(Right.Priorities);
        app.MapGet("/api/route-priorities/events", (PriorityDesk desk, ClaimsPrincipal user) => Results.Ok(desk.Events(TokenSignIn.Of(user)).Events)).Takes(Right.Priorities);

        // The customer types of the latest import and the ranks the planners gave them (the Demand Priority module).
        app.MapGet("/api/customer-types", (CustomerTypeDesk desk) => Results.Ok(new { Typed = desk.Typed(), Types = desk.List() }));
        app.MapPost("/api/customer-types", (CustomerTypePost post, CustomerTypeDesk desk, ClaimsPrincipal user) =>
            post.CustomerType is not string type ? Wrong("The field 'customerType' is required.")
            : post.Rank is long rank ? Done(desk.Set(TokenSignIn.Of(user), type, rank, post.Note))
            : Done(desk.Remove(TokenSignIn.Of(user), type, post.Note))).Takes(Right.DemandPriorities);
        app.MapGet("/api/customer-types/events", (CustomerTypeDesk desk) => Results.Ok(desk.Log()));

        app.MapGet("/api/bins/codes", (BinMasterDesk desk) => Results.Ok(desk.Codes()));
        app.MapPost("/api/bins/codes", (BinMeaning meaning, BinMasterDesk desk, ClaimsPrincipal user) => Done(desk.Mark(TokenSignIn.Of(user), meaning))).Takes(Right.Bins);
        app.MapGet("/api/bins/sizes", (BinMasterDesk desk) => Results.Ok(desk.Measures()));
        app.MapPost("/api/bins/sizes", (BinTerms terms, BinMasterDesk desk, ClaimsPrincipal user) =>
        {
            (int changed, string? refusal) = desk.Measure(TokenSignIn.Of(user), terms);
            return refusal == null ? Results.Ok(new { Changed = changed }) : Wrong(refusal);
        }).Takes(Right.Bins);

        // What an export would tell now: GET /api/orders?day=yyyy-MM-dd[&all=true]. The newest plan without a day.
        app.MapGet("/api/orders", (DateOnly? day, bool? all, PurchasingDesk desk) =>
            (day ?? (desk.Days() is [DateOnly newest, ..] ? newest : null)) is DateOnly d && desk.Open(d, all == true) is PurchasingBook book ? Results.Ok(book) : Results.Problem("No such plan has been published.", statusCode: 404));
        app.MapGet("/api/orders/exports", (DateOnly? day, PurchasingDesk desk) => Results.Ok(desk.Exports(day)));
        // The act: the lines are recorded as told. They are read back, as often as needed, by the export's number.
        app.MapPost("/api/orders/exports", (ExportPost post, PurchasingDesk desk, ClaimsPrincipal user) =>
        {
            if (post.Day is not DateOnly day) return Wrong("The field 'day' (yyyy-MM-dd) is required.");
            (BuyerExport? export, string? refusal) = desk.Export(TokenSignIn.Of(user), day, post.All, post.Seen);
            return export != null ? Results.Created($"/api/orders/exports/{export.Id}", export) : Results.Problem(refusal, statusCode: 409);
        }).Takes(Right.Orders);
        // GET /api/orders/exports/{id}[?format=xlsx|csv|json]: its lines, or the file.
        app.MapGet("/api/orders/exports/{id:long}", (long id, string? format, PurchasingDesk desk) =>
            desk.Find(id) is not var (export, lines) ? Results.Problem($"Export {id} does not exist, or its lines were not stored.", statusCode: 404)
                : format == null ? Results.Ok(new { Export = export, Lines = lines }) : FileOf($"orders-{export.Day:yyyy-MM-dd}-{id}", format, () => PurchasingDesk.Frame(lines)));

        // GET /api/requests[?settled=true][&format=xlsx|csv|json]
        app.MapGet("/api/requests", (bool? settled, string? format, RequestDesk desk) =>
            format == null ? Results.Ok(desk.List(settled == true)) : FileOf("erp-changes", format, () => ChangeRequests.Frame(desk.List(settled == true))));
        app.MapPost("/api/requests/{id:long}/withdraw", (long id, WithdrawPost post, RequestDesk desk, ClaimsPrincipal user) => Done(desk.Withdraw(TokenSignIn.Of(user), id, post.Reason, post.Note))).Takes(Right.Requests);
    }

    private static IResult FileOf(string name, string format, Func<DataFrame> rows)
    {
        if (ExportFile.Of(format) is not ExportFormat f) return Wrong($"Unknown format '{format}'. Available: {string.Join(", ", ExportFile.Formats.Select(k => k.Kind))}.");
        using DataFrame table = rows();
        return Results.File(ExportFile.Bytes(table, f.Kind, name), f.ContentType, $"{name}.{f.Kind}");
    }

    private static IResult Done(string? refusal) => refusal == null ? Results.NoContent() : Wrong(refusal);

    private static IResult Wrong(string? why) => Results.Problem(why, statusCode: 400);
}
