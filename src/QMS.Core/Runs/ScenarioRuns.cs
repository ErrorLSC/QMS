using QMS.Core.Decisions;
using QMS.Core.Scenarios;
using QMS.Core.Storage;

namespace QMS.Core.Runs;

/// <summary>
/// What publishing a scenario did: <paramref name="Release"/> what is in doubt of its order history, the plan held and
/// nothing done where <see cref="Held"/>; else the tables moved, the change requests raised for the ERP, and the overrides,
/// route priorities and forecasts left in production for a while.
/// </summary>
public sealed record ScenarioPublication(
    Scenario Scenario, DateOnly Day, ReleaseCase Release, IReadOnlyList<string> Moved, IReadOnlyList<ChangeRequest> Requests,
    IReadOnlyList<ProductionOverride> Overrides, IReadOnlyList<ProductionPriority> Priorities, IReadOnlyList<ProductionForecast> Forecasts)
{
    public bool Held => Release.Held;
}

/// <summary>A scenario run and published by the settings: one way for the command line and the planners' pages.</summary>
public static class ScenarioRuns
{
    /// <summary>Runs the whole chain for the scenario on its own branch, as of the newest published day, its cells laid over the master data.</summary>
    /// <param name="begun">Told the run's base, once it is ready.</param>
    /// <exception cref="InvalidOperationException">The scenario is discarded or published, or there is no plan to run it against.</exception>
    public static List<Written> Run(
        QmsConfig file, PlanLake lake, ScenarioStore store, long id, string by, Action<Scenario, int, ScenarioRun>? begun = null, Action<ChainProgress>? told = null)
    {
        Scenario scenario = Find(store, id);
        if (scenario.State == ScenarioStore.Discarded) throw new InvalidOperationException($"Scenario {scenario.Name} is discarded.");
        scenario = store.Running(id);
        List<ScenarioOverlay> overlays = [.. store.Overlays(id).Select(o => o.Overlay)];
        var (run, start) = ScenarioLake.Begin(
            lake, scenario, overlays, by, Stores.Planners(file), file.DemandDate, Stores.Standing(file), store.Priorities(id), Stores.Produced(file), Stores.Inactive(file),
            store.Forecasts(id), Stores.Adjusted(file));
        begun?.Invoke(scenario, overlays.Count, start);
        List<Written> written = Chain.Run(Chain.Of(file), run, file, told);
        store.Ran(id, scenario.ChangedAt, start);
        return written;
    }

    /// <summary>
    /// Publishes the scenario's run as the official plan of its day, unless its order history is in doubt and nobody entitled
    /// has approved it. Its master-data cells go to the ERP as change requests; those that compete with the measured, and its
    /// route priorities, stay in production for <paramref name="days"/> days from the run's.
    /// </summary>
    /// <exception cref="InvalidOperationException">It has no run of its cells as they are, what is published moved since, or a draft waits.</exception>
    public static ScenarioPublication Publish(QmsConfig file, PlanLake lake, ScenarioStore store, long id, int days, string by)
    {
        if (days < 1) throw new ArgumentException($"An override is valid a day at least, not {days}.", nameof(days));
        var (scenario, run) = store.Publishable(id);
        List<ScenarioOverlay> cells = [.. store.Overlays(id).Select(o => o.Overlay)];
        ReleaseCase release = new PlanReleases(file.OverridesPath).Of(Stores.Open(file, run.BaseDay, scenario.Branch));
        if (release.Held) return new(scenario, run.BaseDay, release, [], [], [], [], []);
        List<string> moved = ScenarioLake.Publish(lake, scenario, run);
        store.Published(id, run, moved.Count, by);
        ProductionOverrides production = new(store.Path);
        return new(
            scenario, run.BaseDay, release, moved, new ChangeRequests(store.Path).Raise(id, cells, new LakeWarehouse(lake), by),
            production.Make(id, cells, run.BaseDay, days, by), production.MakePriorities(id, store.Priorities(id), run.BaseDay, days, by),
            production.MakeForecasts(id, run.BaseDay, by));
    }

    /// <summary>Main's figures and the scenario's of <paramref name="day"/>, the scenario's weights overlaid.</summary>
    public static List<KpiComparison> Figures(PlanLake lake, ScenarioStore store, Scenario scenario, DateOnly day)
    {
        LakeWarehouse warehouse = new(lake);
        ScenarioWarehouse laid = new(warehouse, [.. store.Overlays(scenario.Id).Select(o => o.Overlay)]);
        return ScenarioKpis.Compare(
            ScenarioKpis.Of(lake, day, PlanLake.Main, warehouse, warehouse),
            ScenarioKpis.Of(lake, day, scenario.Branch, laid, warehouse));
    }

    private static Scenario Find(ScenarioStore store, long id) => store.Find($"{id}") ?? throw new ArgumentException($"There is no scenario {id}.");
}
