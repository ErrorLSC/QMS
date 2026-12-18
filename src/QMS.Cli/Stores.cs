using QMS.Core.Storage;

namespace QMS.Cli;

/// <summary>A store opened for a command, with what it holds open.</summary>
internal sealed class OpenStore(ITableStore store, IDisposable? owned) : IDisposable
{
    public ITableStore Store { get; } = store;

    public void Dispose() => owned?.Dispose();
}

/// <summary>Where a command reads and writes, by the settings' [lake].</summary>
internal static class Stores
{
    /// <summary>
    /// The lake where it is the chain's store ([lake] primary), its raw tables from the lake too with [lake] raw (the
    /// database is not opened then) or else from the database; without, the database. A run as of
    /// <paramref name="asOf"/> reads the lake's tables as of that day.
    /// </summary>
    public static OpenStore Open(FileInfo database, QmsConfig config, DateOnly asOf)
    {
        if (config.Lake?.Primary == true && config.PlanLake is PlanLake lake)
        {
            if (config.Lake.Raw == true) return new(new LakeStore(lake, new LakeWarehouse(lake), asOf), null);
            DuckDbStore warehouse = new(database.FullName);
            return new(new LakeStore(lake, warehouse, asOf), warehouse);
        }
        DuckDbStore db = new(database.FullName);
        return new(db, db);
    }

    /// <summary>For reading only: the lake's tables as last kept.</summary>
    public static OpenStore Reading(FileInfo database, QmsConfig config) => Open(database, config, DateOnly.MaxValue);
}
