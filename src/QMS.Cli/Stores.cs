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
    public static LakeStore Open(QmsConfig config, DateOnly asOf, string branch = PlanLake.Draft)
    {
        if (config.PlanLake is not PlanLake lake)
            throw new NoStoreException(config.Source == null
                ? $"No settings file: QMS keeps its tables in a lake, named by [lake] path (copy qms.sample.toml to {QmsConfig.DefaultFile})."
                : $"{config.Source} has no [lake] path: QMS keeps its tables in a lake.");
        return new LakeStore(lake, new LakeWarehouse(lake), asOf, branch) { Planners = Planners(config), Inactive = Inactive(config), DemandDate = config.DemandDate, Standing = Standing(config)(asOf), Manual = Produced(config)(asOf) };
    }

    /// <summary>The route priorities the planners keep, where the settings name their file; none else.</summary>
    public static IReadOnlyList<QMS.Core.Route.RoutePriority> Planners(QmsConfig config) =>
        config.OverridesPath is string path ? new QMS.Core.Route.RoutePriorities(path).All() : [];

    /// <summary>The loadings settled with the vendors, where the settings name the planners' file; none else.</summary>
    public static IReadOnlyList<QMS.Core.Decisions.LoadingAgreement> Agreed(QmsConfig config) =>
        config.OverridesPath is string path && File.Exists(path) ? new QMS.Core.Decisions.LoadingAgreements(path).Now() : [];

    /// <summary>The items planning leaves out, where the settings name the planners' file; none else.</summary>
    public static IReadOnlyList<QMS.Core.Decisions.InactiveItem> Inactive(QmsConfig config) =>
        config.OverridesPath is string path && File.Exists(path) ? new QMS.Core.Decisions.InactiveItems(path).Now() : [];

    /// <summary>The planners' file of the settings' [overrides] path: their decisions and scenarios.</summary>
    /// <exception cref="NoStoreException">The settings have no [overrides] path.</exception>
    public static string Overrides(QmsConfig config) =>
        config.OverridesPath ?? throw new NoStoreException(config.Source == null
            ? $"No settings file: the planners' file is named by [overrides] path (copy qms.sample.toml to {QmsConfig.DefaultFile})."
            : $"{config.Source} has no [overrides] path: the planners' decisions and scenarios are kept there.");

    /// <summary>For reading only: the lake's tables as last kept.</summary>
    public static LakeStore Reading(QmsConfig config) => Open(config, DateOnly.MaxValue);

    /// <summary>The production overrides valid on a day, from the planners' file; none without one.</summary>
    public static Func<DateOnly, IReadOnlyList<QMS.Core.Scenarios.ScenarioOverlay>> Standing(QmsConfig config) => day =>
        config.OverridesPath is string path && File.Exists(path) ? new QMS.Core.Scenarios.ProductionOverrides(path).ValidOn(day) : [];

    /// <summary>The route priorities published scenarios left valid on a day (the manual tier), from the planners' file; none without one.</summary>
    public static Func<DateOnly, IReadOnlyList<QMS.Core.Route.RoutePriority>> Produced(QmsConfig config) => day =>
        config.OverridesPath is string path && File.Exists(path) ? new QMS.Core.Scenarios.ProductionOverrides(path).PrioritiesOn(day) : [];

    /// <summary>Warns of the production overrides valid on <paramref name="asOf"/> that end within a week: the statistics take over then.</summary>
    public static void WarnEnding(QmsConfig config, DateOnly asOf)
    {
        if (config.OverridesPath is not string path || !File.Exists(path)) return;
        QMS.Core.Scenarios.ProductionOverrides kept = new(path);
        foreach (QMS.Core.Scenarios.ProductionPriority p in kept.Priorities().Where(p => p.ValidOn(asOf) && p.EndedOn == null && p.Until <= asOf.AddDays(QMS.Core.Scenarios.ProductionOverrides.WarnDays)))
            Spectre.Console.AnsiConsole.MarkupLine(
                $"[yellow]Route priority {p.Id} ({p.Priority.Priority} of {Spectre.Console.Markup.Escape(string.Join(" ", new[] { p.Priority.ITEMNUM, p.Priority.Warehouse, p.Priority.VendorCode, p.Priority.TransportMode }.Select(k => k ?? "*")))}, scenario {Spectre.Console.Markup.Escape(p.Scenario)}) ends {p.Until:yyyy-MM-dd}.[/]");
        foreach (QMS.Core.Scenarios.ProductionOverride o in kept.Ending(asOf))
            Spectre.Console.AnsiConsole.MarkupLine(
                $"[yellow]Override {o.Id} ({Spectre.Console.Markup.Escape(o.Cell.Cell)} = {Spectre.Console.Markup.Escape(o.Cell.Value)}, scenario {Spectre.Console.Markup.Escape(o.Scenario)}) ends {o.Until:yyyy-MM-dd}: the measured days take over then.[/]");
    }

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
