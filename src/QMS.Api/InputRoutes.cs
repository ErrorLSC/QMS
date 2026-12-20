using System.Security.Claims;
using QMS.Core.Accounts;
using QMS.Core.Demand;
using QMS.Core.Scenarios;
using static QMS.Api.Answers;

namespace QMS.Api;

/// <summary>A cell to take out of a scenario: its table, column and key.</summary>
public sealed record CellPost(string? Table, string? Column, string? ItemNum = null, string? Warehouse = null, string? VendorCode = null, string? TransportMode = null);

/// <summary>The planner's own forecast of an item: pieces month by month, what they were worked out from (a draft's basis; none: by hand), and a new product's safety stock.</summary>
public sealed record ForecastPost(string? ItemNum, string? Warehouse, MonthPieces[]? Months, string? Reason = null, string? Note = null, ForecastBasis? Basis = null, double? Safety = null);

/// <summary>An item's forecast in a scenario, by its months.</summary>
public sealed record ForecastSpan(string? ItemNum, string? Warehouse, DateOnly? From, DateOnly? To);

/// <summary>A forecast to work out of its basis, nothing kept.</summary>
public sealed record ForecastDraftPost(string? ItemNum, string? Warehouse, DateOnly? From, DateOnly? To, ForecastBasis? Basis);

/// <summary>A route priority of a scenario: the routes its keys match, those left out matching any.</summary>
public sealed record ScenarioPriorityPost(long? Priority, string? ItemNum = null, string? Warehouse = null, string? VendorCode = null, string? TransportMode = null, string? Reason = null, string? Note = null);

/// <summary>An active change to end: its kind and id as listed, from which plan day on (left out: the next plan), and why.</summary>
public sealed record EndPost(string? Kind, long? Id, DateOnly? On = null, string? Reason = null, string? Note = null);

/// <summary>
/// What a scenario is given beside its cells (<see cref="Scenarios"/>), what there is to know before, and what published
/// ones left in production (<see cref="InputDesk"/>).
/// </summary>
internal static class InputRoutes
{
    public static void Map(WebApplication app)
    {
        // What may be entered, for which vendors, warehouses and months.
        app.MapGet("/api/scenarios/choices", (InputDesk desk) =>
        {
            InputChoices choices = desk.Choices();
            return Results.Ok(new { PlanDay = desk.PlanDay(), choices.Vendors, choices.Warehouses, choices.Months, Kinds = InputKinds.All });
        });
        app.MapPost("/api/scenarios/{id:long}/overlays/remove", (long id, CellPost post, InputDesk desk, ScenarioStore store, ClaimsPrincipal user) =>
            Missing(("table", post.Table), ("column", post.Column)) ?? Closed(id, store) ?? Removed(desk.Remove(TokenSignIn.Of(user), id,
                new ScenarioOverlay(post.Table!.Trim(), Blank(post.ItemNum), Blank(post.Warehouse), Blank(post.VendorCode), Blank(post.TransportMode), post.Column!.Trim(), "")))).Takes(Right.Scenarios);
        // The file is the body (text/csv), as a page would take it: POST …/overlays/import[?name=changes.csv]
        app.MapPost("/api/scenarios/{id:long}/overlays/import", async (long id, string? name, HttpRequest request, InputDesk desk, ScenarioStore store, ClaimsPrincipal user) =>
        {
            if (Closed(id, store) is IResult no) return no;
            if (request.ContentLength > OverlayFile.Most) return Results.Problem($"The file is too large. The maximum size is {OverlayFile.Most / 1024 / 1024} MB.", statusCode: 413);
            using MemoryStream file = new();
            await request.Body.CopyToAsync(file, request.HttpContext.RequestAborted);
            (int set, string? refusal) = desk.Import(TokenSignIn.Of(user), id, file.ToArray(), Blank(name) ?? "The file");
            return refusal == null ? Results.Ok(new { Set = set }) : Wrong(refusal);
        }).Takes(Right.Scenarios);

        app.MapGet("/api/scenarios/{id:long}/forecasts", (long id, ScenarioStore store) => store.Find($"{id}") is null ? NoScenario(id)
            : Results.Ok(ForecastEntry.Of(store.Forecasts(id)).Select(e => new { e.Item, e.Warehouse, e.From, e.To, e.Pieces, e.Basis, e.Safety, e.Reason, e.Why, e.Rows })));
        app.MapPost("/api/scenarios/{id:long}/forecasts", (long id, ForecastPost post, InputDesk desk, ScenarioStore store, ClaimsPrincipal user) =>
            Missing(("itemNum", post.ItemNum), ("warehouse", post.Warehouse), ("months", post.Months is { Length: > 0 } ? post.Months : null)) ?? Wholly(post.Months!) ?? Closed(id, store) ?? Done(desk.Set(TokenSignIn.Of(user), id,
                new NewForecast(post.ItemNum!.Trim(), post.Warehouse!.Trim(), post.Months!, post.Basis, post.Safety, Blank(post.Reason), post.Note)))).Takes(Right.Scenarios);
        // Worked out again from its basis, on the plan published now.
        app.MapPost("/api/scenarios/{id:long}/forecasts/recalculate", (long id, ForecastSpan post, InputDesk desk, ScenarioStore store, ClaimsPrincipal user) =>
        {
            if ((Incomplete(post) ?? Closed(id, store)) is IResult no) return no;
            return desk.Entry(id, post.ItemNum!.Trim(), post.Warehouse!.Trim(), post.From!.Value, post.To!.Value) is ForecastEntry entry
                ? Done(desk.Again(TokenSignIn.Of(user), id, entry)) : None("The scenario contains no such entry.");
        }).Takes(Right.Scenarios);
        app.MapPost("/api/scenarios/{id:long}/forecasts/remove", (long id, ForecastSpan post, InputDesk desk, ScenarioStore store, ClaimsPrincipal user) =>
            Incomplete(post) ?? Closed(id, store) ?? Removed(desk.Remove(TokenSignIn.Of(user), id, post.ItemNum!.Trim(), post.Warehouse!.Trim(), post.From!.Value, post.To!.Value))).Takes(Right.Scenarios);

        app.MapGet("/api/scenarios/{id:long}/route-priorities", (long id, ScenarioStore store) => store.Find($"{id}") is null ? NoScenario(id) : Results.Ok(store.Priorities(id)));
        app.MapPost("/api/scenarios/{id:long}/route-priorities", (long id, ScenarioPriorityPost post, InputDesk desk, ScenarioStore store, ClaimsPrincipal user) =>
            Missing(("priority", post.Priority)) ?? Closed(id, store) ?? Done(desk.Set(TokenSignIn.Of(user), id, new ScenarioOverlay(InputKinds.RoutePriority, Blank(post.ItemNum), Blank(post.Warehouse), Blank(post.VendorCode),
                Blank(post.TransportMode), "Priority", post.Priority!.Value.ToString(System.Globalization.CultureInfo.InvariantCulture), post.Note, Blank(post.Reason))))).Takes(Right.Scenarios);
        app.MapPost("/api/scenarios/{id:long}/route-priorities/remove", (long id, PriorityEnd post, InputDesk desk, ScenarioStore store, ClaimsPrincipal user) =>
            Closed(id, store) ?? Removed(desk.Remove(TokenSignIn.Of(user), id, Blank(post.ItemNum), Blank(post.Warehouse), Blank(post.VendorCode), Blank(post.TransportMode)))).Takes(Right.Scenarios);

        // What to know of an item before its forecast is entered; how each statistical method does on it; a forecast worked out. They keep nothing: for every account.
        app.MapGet("/api/forecasts/case", (string item, string warehouse, InputDesk desk) =>
        {
            ForecastCase found = desk.Case(item.Trim(), warehouse.Trim());
            return found.Refusal == null ? Results.Ok(found) : Wrong(found.Refusal);
        });
        app.MapGet("/api/forecasts/methods", (string item, string warehouse, InputDesk desk) =>
        {
            (MethodTrials? trials, string? refusal) = desk.Trials(item.Trim(), warehouse.Trim());
            return trials != null ? Results.Ok(trials) : Wrong(refusal);
        });
        app.MapPost("/api/forecasts/draft", (ForecastDraftPost post, InputDesk desk) =>
        {
            if (Missing(("itemNum", post.ItemNum), ("warehouse", post.Warehouse), ("from", post.From), ("to", post.To), ("basis", post.Basis)) is IResult missing) return missing;
            (ForecastDraft? draft, string? refusal) = desk.Draft(post.ItemNum!.Trim(), post.Warehouse!.Trim(), post.From!.Value, post.To!.Value, post.Basis!);
            return draft != null ? Results.Ok(draft) : Wrong(refusal);
        });

        // What published scenarios left in production: GET /api/active-changes[?ended=true], those over or ended too.
        app.MapGet("/api/active-changes", (bool? ended, InputDesk desk) =>
        {
            DateOnly day = desk.PlanDay() ?? DateOnly.FromDateTime(DateTime.Today);
            return Results.Ok(desk.Production().Where(s => ended == true || s.Open(day)));
        });
        app.MapPost("/api/active-changes/end", (EndPost post, InputDesk desk, ClaimsPrincipal user) =>
            Missing(("kind", post.Kind), ("id", post.Id)) ?? Done(desk.End(TokenSignIn.Of(user), post.Kind!.Trim(), post.Id!.Value, post.On, Blank(post.Reason), post.Note))).Takes(Right.EndInForce);
    }

    private static IResult Done(string? refusal) => refusal == null ? Results.NoContent() : Wrong(refusal);

    private static IResult Removed((bool Removed, string? Refusal) done) => done.Refusal != null ? Wrong(done.Refusal) : done.Removed ? Results.NoContent() : None("The scenario contains no such entry.");

    private static IResult? Wholly(MonthPieces[] months) => months.Any(m => m == null || m.Month == default) ? Wrong("Each month requires 'month' (yyyy-MM-dd) and 'quantity'.") : null;

    private static IResult? Incomplete(ForecastSpan post) => Missing(("itemNum", post.ItemNum), ("warehouse", post.Warehouse), ("from", post.From), ("to", post.To));

    private static IResult NoScenario(long id) => None($"Scenario {id} does not exist.");

    /// <summary>Why nothing of the scenario can be changed: there is none (404), or it is published or discarded (409).</summary>
    private static IResult? Closed(long id, ScenarioStore store) => store.Find($"{id}") switch
    {
        null => NoScenario(id),
        { State: ScenarioStore.Discarded or ScenarioStore.PublishedState } s => Results.Problem($"Scenario {s.Name} is {s.State} and cannot be changed.", statusCode: 409),
        _ => null,
    };
}
