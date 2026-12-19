using QMS.Core.Storage;

namespace QMS.Cli;

/// <summary>A command needs a store (the lake, the planners' file), and the settings name none.</summary>
internal sealed class NoStoreException(string message) : Exception(message);

/// <summary>Where a command reads and writes: the settings' lake.</summary>
internal static class Stores
{
    /// <summary>
    /// The lake of the settings' [lake] path, a run as of <paramref name="asOf"/> reading its tables as of that day and
    /// the warehouse's raw tables imported into it (qms lake import).
    /// </summary>
    /// <exception cref="NoStoreException">The settings have no [lake] path.</exception>
    public static LakeStore Open(QmsConfig config, DateOnly asOf)
    {
        if (config.PlanLake is not PlanLake lake)
            throw new NoStoreException(config.Source == null
                ? $"No settings file: QMS keeps its tables in a lake, named by [lake] path (copy qms.sample.toml to {QmsConfig.DefaultFile})."
                : $"{config.Source} has no [lake] path: QMS keeps its tables in a lake.");
        return new LakeStore(lake, new LakeWarehouse(lake), asOf) { Planners = Planners(config), DemandDate = config.DemandDate };
    }

    /// <summary>The route priorities the planners keep, where the settings name their file; none else.</summary>
    public static IReadOnlyList<QMS.Core.Route.RoutePriority> Planners(QmsConfig config) =>
        config.OverridesPath is string path ? new QMS.Core.Route.RoutePriorities(path).All() : [];

    /// <summary>The planners' file of the settings' [overrides] path: their decisions and scenarios.</summary>
    /// <exception cref="NoStoreException">The settings have no [overrides] path.</exception>
    public static string Overrides(QmsConfig config) =>
        config.OverridesPath ?? throw new NoStoreException(config.Source == null
            ? $"No settings file: the planners' file is named by [overrides] path (copy qms.sample.toml to {QmsConfig.DefaultFile})."
            : $"{config.Source} has no [overrides] path: the planners' decisions and scenarios are kept there.");

    /// <summary>For reading only: the lake's tables as last kept.</summary>
    public static LakeStore Reading(QmsConfig config) => Open(config, DateOnly.MaxValue);

    /// <summary>
    /// Warns of the change requests published scenarios left that the ERP has not taken yet: the plan runs on the ERP's
    /// master data only, so those cells are not in it. Nothing without a planners' file.
    /// </summary>
    public static void WarnPending(QmsConfig config)
    {
        if (config.OverridesPath is not string path || !File.Exists(path)) return;
        foreach (var (scenario, count) in new QMS.Core.Scenarios.ChangeRequests(path).PendingByScenario())
            Spectre.Console.AnsiConsole.MarkupLine(
                $"[yellow]Scenario {Spectre.Console.Markup.Escape(scenario)}: {count} master-data {(count == 1 ? "change" : "changes")} not yet in the ERP: this plan does not have {(count == 1 ? "it" : "them")} (qms request list).[/]");
    }
}
