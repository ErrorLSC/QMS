using QMS.Core.Scenarios;
using QMS.Core.Storage;

namespace QMS.Core.Runs;

/// <summary>What an import did: its tables, and the change requests the ERP's values now settle.</summary>
public sealed record ImportDone(IReadOnlyList<LakeImported> Tables, int Applied, int Superseded)
{
    public int Written => Tables.Count(t => t.Done is LakeImport.Imported or LakeImport.Seeded);

    /// <summary>In words, for the record of the job.</summary>
    public string Said => string.Create(System.Globalization.CultureInfo.InvariantCulture, $"{Written} tables imported and verified, {Tables.Sum(t => t.Rows):N0} rows.")
        + (Applied > 0 ? $" {Applied} ERP change {(Applied == 1 ? "request" : "requests")} applied." : "")
        + (Superseded > 0 ? $" {Superseded} ERP change {(Superseded == 1 ? "request" : "requests")} superseded by another value." : "");
}

/// <summary>The warehouse imported into the lake, what it did kept (<see cref="ImportLog"/>), and what follows from it: one way for the command line, the pages and the API.</summary>
public static class WarehouseImport
{
    /// <param name="overrides">The planners' file; without one no change request is settled.</param>
    public static ImportDone Run(PlanLake lake, string database, string? overrides, string by, Action<int, int, string>? told = null)
    {
        IReadOnlyList<LakeImported> tables = LakeImport.Run(database, lake, told);
        if (overrides != null) new ImportLog(overrides).Add(Path.GetFileName(database), File.GetLastWriteTimeUtc(database), by, tables);
        // What the ERP holds now settles the published scenarios' change requests.
        var (applied, superseded) = overrides != null && File.Exists(overrides) ? new ChangeRequests(overrides).Reconcile(new LakeWarehouse(lake), by) : (0, 0);
        return new(tables, applied, superseded);
    }
}
