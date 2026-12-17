using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Storage;

namespace QMS.Core.Demand;

/// <summary>ITEM_SAFETY, the latest safety stock of each item and warehouse. It has no log.</summary>
public static class SafetyTable
{
    public const string Name = "ITEM_SAFETY";

    /// <summary>
    /// Computes the safety stock as of <paramref name="asOf"/> by the classification in ITEM_DEMAND_TYPE and merges it
    /// into the table, in one transaction. A row that comes out the same keeps its SafetyCalcDate, and an item without
    /// orders its row.
    /// </summary>
    /// <returns>The rows inserted and those updated.</returns>
    public static (int New, int Changed) Update(DuckDbAdbc database, DateOnly asOf, SafetyParams? settings = null)
    {
        (int, int) counts = default;
        database.InTransaction(() =>
        {
            using DataFrame lines = database.Query("SELECT ITEMNUM, Warehouse, LODTE, LQORD FROM DEMANDHISTORY");
            using DataFrame replacements = database.Query("SELECT ITEMNUM_PARENT, ITEMNUM_CHILD, TYPE, USING_EXISTING FROM DPS");
            using DataFrame classes = database.Query($"SELECT * FROM {DemandTypeTable.Name}");
            using DataFrame costs = database.Query("SELECT ITEMNUM, ISCST FROM IIM");
            using DataFrame warehouseItems = database.Query("SELECT ITEMNUM, Warehouse, WLEAD, WSAFE FROM IWI");
            using DataFrame stored = database.Query($"SELECT ITEMNUM, Warehouse, RecommendedServiceLevel, DynamicSafetyStock, FinalSafetyStock, SafetyCalcDate FROM {Name}");
            using DataFrame computed = SafetyStock.Of(
                lines.AsQueryable<DemandLine>(), replacements.AsQueryable<Replacement>(), classes.AsQueryable<DemandClass>(), costs.AsQueryable<ItemCost>(),
                warehouseItems.AsQueryable<WarehouseItem>(), asOf, settings).ToDataFrame();

            IQueryable<ItemSafety> table = stored.AsQueryable<ItemSafety>(), safeties = computed.AsQueryable<ItemSafety>();

            var differing =
                from s in safeties
                join t in table on new { s.ITEMNUM, s.Warehouse } equals new { t.ITEMNUM, t.Warehouse } into found
                from t in found.DefaultIfEmpty()
                where t == null || t.RecommendedServiceLevel != s.RecommendedServiceLevel || t.DynamicSafetyStock != s.DynamicSafetyStock || t.FinalSafetyStock != s.FinalSafetyStock
                select new { IsNew = t == null };
            counts = (differing.Count(d => d.IsNew), differing.Count(d => !d.IsNew));

            using DataFrame merged = table.Merge(safeties, t => new { t.ITEMNUM, t.Warehouse }, s => new { s.ITEMNUM, s.Warehouse })
                .WhenMatched(
                    (t, s) => t.RecommendedServiceLevel != s.RecommendedServiceLevel || t.DynamicSafetyStock != s.DynamicSafetyStock || t.FinalSafetyStock != s.FinalSafetyStock,
                    then => then.Update())
                .WhenNotMatchedByTarget(then => then.Insert())
                .IncludeNulls() // a whole row's null is written too, not passed over
                .ToDataFrame();

            database.Execute($"DELETE FROM {Name}");
            database.Append(Name, merged);
        });
        return counts;
    }
}
