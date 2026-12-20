using QMS.Core.Storage;

namespace QMS.Core.Runs;

/// <summary>A run needs a store (the lake, the planners' file), and the settings name none.</summary>
public sealed class NoStoreException(string message) : Exception(message);

/// <summary>Where a run reads and writes: the settings' lake, and what of the planners' file it takes into account.</summary>
public static class Stores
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
        return new LakeStore(lake, new LakeWarehouse(lake), asOf, branch) { Planners = Planners(config), Inactive = Inactive(config), DemandDate = config.DemandDate, Standing = Standing(config)(asOf), Manual = Produced(config)(asOf), ForecastAdjustments = Adjusted(config)(asOf) };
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

    /// <summary>The planners' own forecasts published scenarios left for the runs of a day, from the planners' file; none without one.</summary>
    public static Func<DateOnly, IReadOnlyList<QMS.Core.Demand.ForecastAdjustment>> Adjusted(QmsConfig config) => day =>
        config.OverridesPath is string path && File.Exists(path) ? new QMS.Core.Scenarios.ProductionOverrides(path).ForecastsOn(day) : [];

    /// <summary>The route priorities published scenarios left valid on a day (the manual tier), from the planners' file; none without one.</summary>
    public static Func<DateOnly, IReadOnlyList<QMS.Core.Route.RoutePriority>> Produced(QmsConfig config) => day =>
        config.OverridesPath is string path && File.Exists(path) ? new QMS.Core.Scenarios.ProductionOverrides(path).PrioritiesOn(day) : [];
}
