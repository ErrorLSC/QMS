using QMS.Core.Demand;
using QMS.Core.Storage;

namespace QMS.Core.Scenarios;

/// <summary>
/// A scenario's run in the lake: on a branch of its own (<see cref="Scenario.Branch"/>), made from what is published and
/// never published itself, as of main's newest published day, the master data read with the scenario's overlays.
/// </summary>
public static class ScenarioLake
{
    /// <summary>The tables a run may write: the chain's and its logs.</summary>
    public static IEnumerable<string> Tables => PlanTables.All.Select(t => t.Name).Concat(PlanTables.Logs);

    /// <summary>The day a scenario is planned as of: main's newest published day (of SMART_MRP_ORDERS); null where none is.</summary>
    public static DateOnly? BaseDay(PlanLake lake) =>
        lake.Has(MrpTable.Name) ? lake.LatestDay(MrpTable.Name, DateOnly.MaxValue, PlanLake.Main) : null;

    /// <summary>
    /// Readies a run: each table's branch of the scenario put back at what main holds now (so a run never builds on the
    /// one before), and the store the chain runs on, reading the master data through the overlays.
    /// </summary>
    /// <returns>The store, and the run's base to record once it is done (<see cref="ScenarioStore.Ran"/>).</returns>
    /// <exception cref="InvalidOperationException">No plan is published yet: a scenario is planned against one.</exception>
    /// <param name="planners">The route priorities the planners keep, which the run ranks routes by as the published one did.</param>
    /// <param name="demandDate">The day an order line's demand counts on, as the published run counted it.</param>
    public static (LakeStore Store, ScenarioRun Run) Begin(
        PlanLake lake, Scenario scenario, IReadOnlyList<ScenarioOverlay> overlays, string runBy, IReadOnlyList<Route.RoutePriority>? planners = null,
        Demand.DemandDate demandDate = Demand.DemandDate.Requested, Func<DateOnly, IReadOnlyList<ScenarioOverlay>>? standing = null,
        IReadOnlyList<Route.RoutePriority>? priorities = null, Func<DateOnly, IReadOnlyList<Route.RoutePriority>>? produced = null,
        IReadOnlyList<Decisions.InactiveItem>? inactive = null, IReadOnlyList<ForecastAdjustment>? forecasts = null,
        Func<DateOnly, IReadOnlyList<ForecastAdjustment>>? adjusted = null)
    {
        string[] stale = [.. overlays.Where(o => Overlays.Of(o.Table) is not OverlayTable t || !t.Columns.Contains(o.Column)).Select(o => o.Cell)];
        if (stale.Length > 0)
            throw new InvalidOperationException(
                $"{scenario.Name} sets cells planning no longer reads ({string.Join(", ", stale)}): unset them (qms scenario unset) before it runs.");
        DateOnly day = BaseDay(lake)
            ?? throw new InvalidOperationException("No plan is published yet: a scenario is planned against the published one (qms run, then qms lake publish).");
        Dictionary<string, long?> snapshots = Tables.Where(lake.Has).ToDictionary(t => t, t => lake.SnapshotOf(t, PlanLake.Main));
        foreach (var (table, main) in snapshots) lake.Reset(table, scenario.Branch, main);
        LakeStore store = new(lake, new ScenarioWarehouse(new LakeWarehouse(lake), overlays, scenario.Name), day, scenario.Branch) 
        {
            Planners = planners ?? [], Inactive = inactive ?? [], DemandDate = demandDate, Standing = standing?.Invoke(day) ?? [],
            // Its own forecasts before those published scenarios left: of a month both cover, its own counts.
            ForecastAdjustments = [.. forecasts ?? [], .. adjusted?.Invoke(day) ?? []],
            // The scenario's own priorities, then those published scenarios left in production for the matches it does not set.
            Manual = [.. priorities ?? [], .. (produced?.Invoke(day) ?? []).Where(p => !(priorities ?? []).Any(o => Same(o, p)))],
        };
        return (store, new ScenarioRun(day, snapshots, runBy, DateTime.UtcNow));
    }

    private static bool Same(Route.RoutePriority a, Route.RoutePriority b) =>
        (a.ITEMNUM, a.Warehouse, a.VendorCode, a.TransportMode) == (b.ITEMNUM, b.Warehouse, b.VendorCode, b.TransportMode);

    /// <summary>The tables whose published plans moved since the scenario's run began: it no longer compares with main as it is.</summary>
    public static List<string> Moved(PlanLake lake, ScenarioRun run) =>
        [.. run.MainSnapshots.Where(t => lake.SnapshotOf(t.Key, PlanLake.Main) != t.Value).Select(t => t.Key)];

    /// <summary>
    /// Publishes a scenario's run as the official plan of its day: main moves forward to the scenario's branch on every
    /// table, the day is tagged, and the draft is put on what is now published, so that the next run starts from it.
    /// </summary>
    /// <returns>The tables whose published plan moved.</returns>
    /// <exception cref="InvalidOperationException">
    /// What is published moved since the scenario ran (run it again on the new plan), or a draft waits unpublished (publish
    /// or discard it first): either would be overwritten unseen.
    /// </exception>
    public static List<string> Publish(PlanLake lake, Scenario scenario, ScenarioRun run)
    {
        List<string> moved = Moved(lake, run);
        if (moved.Count > 0)
            throw new InvalidOperationException(
                $"What is published moved since {scenario.Name} ran ({string.Join(", ", moved.Select(t => t.ToLowerInvariant()))}): run it again (qms scenario run {scenario.Id}), then publish.");
        string[] tables = [.. Tables.Where(lake.Has)];
        string[] waiting = [.. tables.Where(t => lake.SnapshotOf(t, PlanLake.Draft) is long d && d != lake.SnapshotOf(t, PlanLake.Main))];
        if (waiting.Length > 0)
            throw new InvalidOperationException(
                $"A draft waits unpublished ({string.Join(", ", waiting.Select(t => t.ToLowerInvariant()))}): publish or discard it first (qms lake publish | discard).");
        List<string> published = [.. tables.Where(t => lake.Publish(t, run.BaseDay, scenario.Branch))];
        foreach (string table in tables.Where(t => lake.SnapshotOf(t, PlanLake.Draft) != null))
            lake.Reset(table, PlanLake.Draft, lake.SnapshotOf(table, PlanLake.Main));
        return published;
    }

    /// <summary>Drops the scenario's branch from every table.</summary>
    /// <returns>The tables it was dropped from.</returns>
    public static int Drop(PlanLake lake, Scenario scenario) => Tables.Count(t => lake.Drop(t, scenario.Branch));

    /// <summary>
    /// The scenario's day of a chain table against main's, line by line by the table's key (<see cref="PlanLake.Diff"/>).
    /// </summary>
    public static LakeDiff Diff(PlanLake lake, Scenario scenario, PlanTable table, DateOnly day) => lake.Diff(table.Name, day, table.Key, scenario.Branch);
}
