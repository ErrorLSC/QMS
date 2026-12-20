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
    /// <param name="horizonWeeks">The weeks planned: a planner's forecast within them introduces an item nobody ordered (<see cref="NewProducts"/>).</param>
    public static TableDelta Update(ITableStore store, DateOnly asOf, DateTime changedAt, ClassifierParams? thresholds = null, int horizonWeeks = ForecastParams.DefaultHorizonWeeks)
    {
        using Sources source = new(store);
        using DataFrame ordered = DemandClassification.Of(source.Lines(), source.Replacements(), source.ItemMasters(), asOf, thresholds).ToDataFrame();
        List<DemandClass> introduced = NewProducts.Classes(source, ordered.AsQueryable<DemandClass>(), asOf, horizonWeeks);
        using DataFrame classes = introduced.Count == 0 ? ordered.Clone() : DataFrame.Concat([ordered, DataFrame.From<DemandClass>(introduced)]);
        Forget(store, source, classes);
        return store.Update(Name, classes, Rules, changedAt, "Demand classification updated", Log);
    }

    /// <summary>
    /// Takes out the items introduced before and not now, their forecast and safety stock with them: an item without orders keeps its
    /// rows, as its history does, but these had never any, and would be planned on for good.
    /// </summary>
    private static void Forget(ITableStore store, Sources source, DataFrame classes)
    {
        DataFrame kept = source.Table(Name);
        using DataFrame introduced = kept.AsQueryable<DemandClass>().Where(c => c.DemandType == NewProducts.Type).ToDataFrame(), over = introduced.Join(classes, Key, JoinType.Anti);
        if (over.IsEmpty) return;
        foreach (string table in new[] { Name, ForecastTable.Name, SafetyTable.Name })
        {
            using DataFrame rows = store.Read(table), left = rows.Join(over, Key, JoinType.Anti);
            store.Overwrite(table, left);
        }
    }
}
