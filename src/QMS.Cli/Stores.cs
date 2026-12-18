using QMS.Core.Storage;

namespace QMS.Cli;

/// <summary>A command needs the lake, and the settings name none.</summary>
internal sealed class NoLakeException(string message) : Exception(message);

/// <summary>Where a command reads and writes: the settings' lake.</summary>
internal static class Stores
{
    /// <summary>
    /// The lake of the settings' [lake] path, a run as of <paramref name="asOf"/> reading its tables as of that day and
    /// the warehouse's raw tables imported into it (qms lake import).
    /// </summary>
    /// <exception cref="NoLakeException">The settings have no [lake] path.</exception>
    public static LakeStore Open(QmsConfig config, DateOnly asOf)
    {
        if (config.PlanLake is not PlanLake lake)
            throw new NoLakeException(config.Source == null
                ? $"No settings file: QMS keeps its tables in a lake, named by [lake] path (copy qms.sample.toml to {QmsConfig.DefaultFile})."
                : $"{config.Source} has no [lake] path: QMS keeps its tables in a lake.");
        return new LakeStore(lake, new LakeWarehouse(lake), asOf);
    }

    /// <summary>For reading only: the lake's tables as last kept.</summary>
    public static LakeStore Reading(QmsConfig config) => Open(config, DateOnly.MaxValue);
}
