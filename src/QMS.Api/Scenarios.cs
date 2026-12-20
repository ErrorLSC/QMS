using QMS.Core.Scenarios;
using QMS.Core.Storage;

namespace QMS.Api;

/// <summary>A scenario as a client asks for it: a name and what it asks.</summary>
public sealed record ScenarioPost(string Name, string? Note = null);

/// <summary>A cell as a client sets it (see <see cref="ScenarioOverlay"/>): the key columns its table needs, the others left out; why, as a reason chosen (<see cref="InputReasons"/>) or a note.</summary>
public sealed record OverlayPost(
    string Table, string Column, string Value, string? ItemNum = null, string? Warehouse = null, string? VendorCode = null, string? TransportMode = null,
    string? Note = null, string? Reason = null);

/// <summary>A scenario as sent: its state, cells and the day its run was as of (none before it runs).</summary>
public sealed record ScenarioView(long Id, string Name, string? Note, string State, string CreatedBy, DateTime CreatedAt, DateTime ChangedAt, int Cells, DateOnly? RunAsOf, string Branch);

/// <summary>
/// The planners' what-if scenarios (<see cref="ScenarioStore"/>): made and given cells here, run from the CLI
/// (<c>qms scenario run</c>); their plans read with GET /api/plans/{table}?ref=scenario-{id}.
/// </summary>
public static class Scenarios
{
    private static ScenarioView View(Scenario s, ScenarioStore store) =>
        new(s.Id, s.Name, s.Note, s.State, s.CreatedBy, s.CreatedAt, s.ChangedAt, store.Overlays(s.Id).Count, store.LastRun(s.Id)?.BaseDay, s.Branch);

    /// <summary>GET /api/scenarios[?discarded=true]: the scenarios, newest first.</summary>
    public static IResult List(bool? discarded, ScenarioStore store) => Results.Ok(store.List(discarded == true).Select(s => View(s, store)));

    /// <summary>POST /api/scenarios: a new scenario, in draft (400 where the name is empty, a number or taken).</summary>
    public static IResult Create(ScenarioPost post, ScenarioStore store)
    {
        try
        {
            Scenario made = store.Create(post.Name ?? "", post.Note, Environment.UserName);
            return Results.Created($"/api/scenarios/{made.Id}", View(made, store));
        }
        catch (ArgumentException e) { return Results.Problem(Message(e), statusCode: 400); }
    }

    /// <summary>GET /api/scenarios/{id}: a scenario (404 where there is none).</summary>
    public static IResult Get(long id, ScenarioStore store) =>
        store.Find($"{id}") is Scenario s ? Results.Ok(View(s, store)) : Results.Problem($"There is no scenario {id}.", statusCode: 404);

    /// <summary>GET /api/scenarios/{id}/overlays: its cells, in the order set.</summary>
    public static IResult Overlays(long id, ScenarioStore store) =>
        store.Find($"{id}") is null ? Results.Problem($"There is no scenario {id}.", statusCode: 404) : Results.Ok(store.Overlays(id));

    /// <summary>
    /// POST /api/scenarios/{id}/overlays: sets cells, all or none, each checked against the master data in the lake (400
    /// naming every one refused; 404 where there is no scenario; 409 where it is discarded). The scenario goes back to draft.
    /// </summary>
    public static IResult SetOverlays(long id, OverlayPost[] cells, ScenarioStore store, PlanLake lake)
    {
        if (store.Find($"{id}") is not Scenario scenario) return Results.Problem($"There is no scenario {id}.", statusCode: 404);
        if (scenario.State == ScenarioStore.Discarded) return Results.Problem($"Scenario {scenario.Name} is discarded.", statusCode: 409);
        ScenarioOverlay[] overlays = [.. cells.Select(c => new ScenarioOverlay(
            c.Table ?? "", Blank(c.ItemNum), Blank(c.Warehouse), Blank(c.VendorCode), Blank(c.TransportMode), c.Column ?? "", c.Value ?? "", c.Note, Blank(c.Reason)))];
        try
        {
            int added = store.Set(id, overlays, new LakeWarehouse(lake), Environment.UserName);
            return Results.Ok(new { Set = overlays.Length, New = added });
        }
        catch (OverlayException e) { return Results.ValidationProblem(new Dictionary<string, string[]> { ["overlays"] = [.. e.Problems] }); }
        catch (InvalidOperationException e) { return Results.Problem(e.Message, statusCode: 409); }
    }

    /// <summary>
    /// GET /api/scenarios/{id}/kpis: its run's figures against the published plan of the same day, side by side (404 where
    /// it has not run; 409 where what is published moved since, or its cells changed: run it again).
    /// </summary>
    public static IResult Kpis(long id, ScenarioStore store, PlanLake lake)
    {
        if (store.Find($"{id}") is not Scenario scenario) return Results.Problem($"There is no scenario {id}.", statusCode: 404);
        if (store.LastRun(id) is not ScenarioRun run) return Results.Problem($"Scenario {scenario.Name} has not run (qms scenario run {id}).", statusCode: 404);
        if (scenario.State == ScenarioStore.Discarded) return Results.Problem($"Scenario {scenario.Name} is discarded.", statusCode: 409);
        if (scenario.State == ScenarioStore.Draft)
            return Results.Problem($"The cells of {scenario.Name} changed since it ran, or its last run did not finish: run it again (qms scenario run {id}).", statusCode: 409);
        if (ScenarioLake.Moved(lake, run) is { Count: > 0 } moved)
            return Results.Problem($"What is published moved since {scenario.Name} ran ({string.Join(", ", moved)}): run it again.", statusCode: 409);
        LakeWarehouse warehouse = new(lake);
        ScenarioWarehouse laid = new(warehouse, [.. store.Overlays(id).Select(o => o.Overlay)]);
        List<KpiComparison> kpis = ScenarioKpis.Compare(
            ScenarioKpis.Of(lake, run.BaseDay, PlanLake.Main, warehouse, warehouse),
            ScenarioKpis.Of(lake, run.BaseDay, scenario.Branch, laid, warehouse));
        return Results.Ok(new { Day = run.BaseDay, Figures = kpis });
    }

    private static string? Blank(string? value) => string.IsNullOrWhiteSpace(value) ? null : value.Trim();

    private static string Message(ArgumentException e) => e.ParamName is string p ? e.Message.Replace($" (Parameter '{p}')", "") : e.Message;
}
