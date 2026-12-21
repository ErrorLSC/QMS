using System.Security.Claims;
using QMS.Core.Accounts;
using QMS.Core.Decisions;
using static QMS.Api.Answers;

namespace QMS.Api;

/// <summary>A line of a plan, with how many pieces where it is asked for.</summary>
public sealed record LinePost(string? ItemNum, string? Warehouse, string? VendorCode, string? TransportMode, long? Quantity = null)
{
    internal PlanLineKey Key(DateOnly day) => new(day, ItemNum!.Trim(), Warehouse!.Trim(), VendorCode!.Trim(), TransportMode!.Trim());

    internal (string, object?)[] Fields => [("itemNum", ItemNum), ("warehouse", Warehouse), ("vendorCode", VendorCode), ("transportMode", TransportMode)];
}

/// <summary>An approver asked, or their answer (<see cref="Approval"/>'s states), for several lines at once; <c>on</c> is today where left out.</summary>
/// <param name="Seen">Of flights: the plan's <c>version</c>. Large orders are answered at the quantities given instead.</param>
public sealed record AnswerPost(DateOnly? Day, string? State, long? ApproverId, LinePost[]? Lines, string? Seen = null, DateOnly? On = null, string? Note = null);

/// <summary>A flight not worth asking for, and why.</summary>
public sealed record DropPost(DateOnly? Day, string? Seen, LinePost? Line, string? Reason, string? Note = null);

/// <summary>An approver asked to release the draft, or their answer; <c>seen</c> is its <c>release.subject</c>, the doubts read.</summary>
public sealed record ReleasePost(DateOnly? Day, string? Seen, string? State, long? ApproverId, DateOnly? On = null, string? Note = null);

/// <summary>An order by hand: the route, how many, and why. The item's figures are the plan's.</summary>
public sealed record ManualPost(DateOnly? Day, string? Seen, LinePost? Line, string? Reason, string? Note = null);

/// <summary>A PO line and the week it sails in, from the plan's own, 0; or held, no sailing counting on it.</summary>
public sealed record SettlePost(string? PoNum, string? PoLine, int? Week = null, bool Hold = false);

/// <summary>PO lines settled with the vendor, or left to the plan again; <c>seen</c> is the plan's <c>version</c>.</summary>
public sealed record LoadingPost(DateOnly? Day, string? Seen, SettlePost[]? Lines);

/// <summary>
/// The acts on a published plan beyond its decisions: what approvers are asked and answer (<see cref="ApprovalDesk"/>),
/// orders by hand (<see cref="OrdersDesk"/>) and loadings settled (<see cref="LoadingDesk"/>). Each names the plan it was
/// made on, so that nothing is done unseen (409 where it is another since).
/// </summary>
internal static class OrderRoutes
{
    private static DateOnly Today => DateOnly.FromDateTime(DateTime.Today);

    public static void Map(WebApplication app)
    {
        // The flights the rule stops. An approver may answer for themselves, whatever their role: the desk says who may, not the route.
        app.MapGet("/api/flights", (DateOnly day, ApprovalDesk desk) => desk.Flights(day) is var (version, cases) ? Results.Ok(new { Day = day, Version = Token(version, day), Cases = cases }) : Unpublished(day));
        app.MapPost("/api/flights/answers", (AnswerPost post, ApprovalDesk desk, Worklist worklist, ClaimsPrincipal user) =>
        {
            if (Incomplete(post, ("seen", post.Seen)) is IResult missing) return missing;
            Person by = TokenSignIn.Of(user);
            DateOnly day = post.Day!.Value;
            return Forbidden(desk, by, post.ApproverId!.Value, post.State!) ?? Result(desk.Answer(by,
                new BatchRequest(day, [.. post.Lines!.Select(l => new AskedFlight(l.Key(day), l.Quantity!.Value))], post.State!, post.ApproverId.Value, post.On ?? Today, post.Note), Seen(post.Seen!, worklist.Version(day), day)));
        });
        app.MapPost("/api/flights/drop", (DropPost post, ApprovalDesk desk, Worklist worklist, ClaimsPrincipal user) =>
            Missing([("day", post.Day), ("seen", post.Seen), ("line", post.Line), .. post.Line?.Fields ?? [], ("reason", post.Reason)])
                ?? Result(desk.Drop(TokenSignIn.Of(user), post.Line!.Key(post.Day!.Value), post.Reason!, post.Note, Seen(post.Seen!, worklist.Version(post.Day.Value), post.Day.Value)))).Takes(Right.Orders);

        app.MapGet("/api/large-orders", (DateOnly day, ApprovalDesk desk) => desk.Large(day) is var (orders, above) ? Results.Ok(new { Day = day, Above = above, Orders = orders }) : Unpublished(day));
        app.MapPost("/api/large-orders/answers", (AnswerPost post, ApprovalDesk desk, ClaimsPrincipal user) =>
        {
            if (Incomplete(post) is IResult missing) return missing;
            Person by = TokenSignIn.Of(user);
            DateOnly day = post.Day!.Value;
            return Forbidden(desk, by, post.ApproverId!.Value, post.State!)
                ?? Result(desk.Answer(by, new OrderBatch(day, [.. post.Lines!.Select(l => new AskedOrder(l.Key(day), l.Quantity!.Value))], post.State!, post.ApproverId.Value, post.On ?? Today, post.Note)));
        });

        // The draft held for its order history: GET /api/draft shows it, its doubts and their subject.
        app.MapPost("/api/draft/answers", (ReleasePost post, ApprovalDesk desk, ClaimsPrincipal user) =>
        {
            if (Missing(("day", post.Day), ("seen", post.Seen), ("state", post.State), ("approverId", post.ApproverId)) is IResult missing) return missing;
            Person by = TokenSignIn.Of(user);
            return Forbidden(desk, by, post.ApproverId!.Value, post.State!) ?? Result(desk.Release(by, post.Day!.Value, post.Seen!, post.State!, post.ApproverId.Value, post.On ?? Today, post.Note));
        });

        // An order by hand: the item and the warehouses it may be for, its figures and routes there, the order.
        app.MapGet("/api/manual-orders/item", (string number, OrdersDesk desk) => desk.Find(number.Trim()) is ItemChoice item ? Results.Ok(item) : None($"Item {number} does not exist in the item master."));
        app.MapGet("/api/manual-orders/quote", (DateOnly day, string item, string warehouse, OrdersDesk desk, Worklist worklist) =>
        {
            if (worklist.Version(day) is not long version) return Unpublished(day);
            (ItemQuote? quote, string? refusal) = desk.Quote(day, item.Trim(), warehouse.Trim());
            return quote != null ? Results.Ok(new { Day = day, Version = Token(version, day), Quote = quote })
                : refusal != null ? Results.Problem(refusal, statusCode: 409) : None($"No figures are available for item {item} at warehouse {warehouse}.");
        });
        app.MapPost("/api/manual-orders", (ManualPost post, OrdersDesk desk, Worklist worklist, ClaimsPrincipal user) =>
        {
            if (Missing([("day", post.Day), ("seen", post.Seen), ("line", post.Line), .. post.Line?.Fields ?? [], ("quantity", post.Line?.Quantity), ("reason", post.Reason)]) is IResult missing) return missing;
            DateOnly day = post.Day!.Value;
            DecisionOutcome done = desk.Order(TokenSignIn.Of(user), post.Line!.Key(day), post.Line.Quantity!.Value, post.Reason!, post.Note, Seen(post.Seen!, worklist.Version(day), day));
            return done.Refusal == null ? Results.Created($"/api/worklist?day={day:yyyy-MM-dd}", done.Decision) : Of(done.Refusal, done.Message);
        }).Takes(Right.Orders);

        app.MapGet("/api/loading", (DateOnly day, LoadingDesk desk, Worklist worklist) =>
            worklist.Version(day) is long version && desk.Open(day) is LoadingBook book
                ? Results.Ok(new { Version = Token(version, day), book.Day, book.Lines, book.Lanes, book.Names, book.Agreed, book.DecidedItems, Weeks = book.Lanes.Keys.Where(v => book.Lines.Any(l => l.VendorCode == v)).ToDictionary(v => v, book.Weeks) })
                : None($"No published loading plan exists for {day:yyyy-MM-dd}."));
        app.MapGet("/api/loading/transfers", (DateOnly day, LoadingDesk desk) =>
            desk.Transfers(day) is TransferBook book
                ? Results.Ok(new { book.Day, book.Lines, book.Open, book.Agreed, book.Names, Weeks = book.Destinations.ToDictionary(to => to, book.Weeks) })
                : None($"No published transfers exist for {day:yyyy-MM-dd}."));
        app.MapPost("/api/loading/settle", (LoadingPost post, LoadingDesk desk, Worklist worklist, ClaimsPrincipal user) =>
        {
            if (Incomplete(post) is IResult missing) return missing;
            // A week left out by mistake would hold the line: to hold one is said.
            if (post.Lines!.FirstOrDefault(l => l.Week == null != l.Hold) is SettlePost unclear) return Wrong($"PO line {unclear.PoNum}-{unclear.PoLine}: specify either 'week' or 'hold': true.");
            DateOnly day = post.Day!.Value;
            return Result(desk.Settle(TokenSignIn.Of(user), day, [.. post.Lines!.Select(l => new SettledLine(l.PoNum!.Trim(), l.PoLine!.Trim(), l.Week))], Seen(post.Seen!, worklist.Version(day), day)));
        }).Takes(Right.Orders);
        app.MapPost("/api/loading/release", (LoadingPost post, LoadingDesk desk, Worklist worklist, ClaimsPrincipal user) =>
            Incomplete(post) ?? Result(desk.Release(TokenSignIn.Of(user), post.Day!.Value, [.. post.Lines!.Select(l => new PoLine(l.PoNum!.Trim(), l.PoLine!.Trim()))],
                Seen(post.Seen!, worklist.Version(post.Day.Value), post.Day.Value)))).Takes(Right.Orders);
    }

    private static IResult Result((DecisionRefusal? Refusal, string? Message) done) => Of(done.Refusal, done.Message);

    private static IResult? Forbidden(ApprovalDesk desk, Person by, long approver, string state) => desk.Barred(by, approver, state) is string no ? Results.Problem(no, statusCode: 403) : null;

    private static IResult? Incomplete(AnswerPost post, params (string, object?)[] more) =>
        Missing([("day", post.Day), ("state", post.State), ("approverId", post.ApproverId), ("lines", post.Lines), .. more, .. (post.Lines ?? []).SelectMany(l => l == null ? [("lines", null)] : l.Fields.Append(("quantity", l.Quantity))).DistinctBy(f => (f.Item1, f.Item2 == null))]);

    private static IResult? Incomplete(LoadingPost post) =>
        Missing([("day", post.Day), ("seen", post.Seen), ("lines", post.Lines), .. (post.Lines ?? []).SelectMany(l => new (string, object?)[] { ("poNum", l?.PoNum), ("poLine", l?.PoLine) }).DistinctBy(f => (f.Item1, f.Item2 == null))]);
}
