using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Changes;
using QMS.Core.Storage;

namespace QMS.Core.Demand;

/// <summary>ITEM_DEMAND_TYPE, the latest classification of each item and warehouse, and its log.</summary>
public static class DemandTypeTable
{
    public const string Name = "ITEM_DEMAND_TYPE", Log = "CHANGELOG_ITEM_DEMANDTYPE";

    /// <summary>The columns that identify a row: an item at a warehouse.</summary>
    public static readonly string[] Key = ["ITEMNUM", "Warehouse"];

    private static readonly DeltaRules Rules = new(Key, Monitored: ["DemandType", "ActivityLevel"], Excluded: ["ClassifyDate"]);

    /// <summary>
    /// Classifies the demand up to <paramref name="asOf"/> and writes what differs from the table, with its log, in one
    /// transaction. A row that comes out the same keeps its ClassifyDate, and an item without orders its row.
    /// </summary>
    /// <param name="changedAt">See <see cref="TableDelta.Between"/>.</param>
    /// <returns>What was written.</returns>
    public static TableDelta Update(DuckDbAdbc database, DateOnly asOf, DateTime changedAt, ClassifierParams? thresholds = null)
    {
        using DataFrame lines = database.Query(DemandHistory.Lines);
        using DataFrame replacements = database.Query("SELECT ITEMNUM_PARENT, ITEMNUM_CHILD, TYPE, USING_EXISTING FROM DPS");
        using DataFrame items = database.Query("SELECT ITEMNUM, RPFLAG FROM IIM");
        using DataFrame classes = DemandClassification.Of(
            lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(), items.AsQueryable<ItemMaster>(), asOf, thresholds).ToDataFrame();
        return new TableWriter(database).Update(Name, classes, Rules, changedAt, "Demand classification updated", Log);
    }
}
