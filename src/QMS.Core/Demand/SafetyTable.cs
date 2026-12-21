using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Fcl;
using QMS.Core.Network;
using QMS.Core.Route;
using QMS.Core.Storage;

namespace QMS.Core.Demand;

/// <summary>ITEM_SAFETY, the latest safety stock of each item and warehouse. It has no log.</summary>
public static class SafetyTable
{
    public const string Name = "ITEM_SAFETY";

    /// <summary>The columns that identify a row: an item at a warehouse (merged on them).</summary>
    public static readonly string[] Key = ["ITEMNUM", "Warehouse"];

    /// <summary>
    /// IWI's items with the lead time of the route each is planned by in place of IWI's (<see cref="SmartMrp.PlannedLeads"/>,
    /// the lead-time tables of this run): a lead time is a route's. An item with no route to take has none.
    /// </summary>
    public static IQueryable<WarehouseItem> PlannedItems(Sources source, CargoRules? cargo)
    {
        IQueryable<WarehouseItem> items = source.WarehouseItems();
        RouteMasters routes = source.Routes(cargo ?? CargoRules.None);
        if (cargo != null) routes = routes with { NeverFly = Cargo.NeverFly(source.Goods(), cargo) };
        IQueryable<ItemLead> leads = SmartMrp.PlannedLeads(items.Select(w => new ItemPlace(w.ITEMNUM, w.Warehouse)), routes);
        return
            from w in items
            join l in leads on new { w.ITEMNUM, w.Warehouse } equals new { l.ITEMNUM, l.Warehouse }
            select new WarehouseItem(w.ITEMNUM, w.Warehouse, l.LeadDays, w.WSAFE);
    }

    /// <summary>
    /// Computes the safety stock as of <paramref name="asOf"/> by the classification in ITEM_DEMAND_TYPE and merges it
    /// into the table, in one transaction. A row that comes out the same keeps its SafetyCalcDate, and an item without
    /// orders its row. Each item covers the lead time of the route it is planned by (<see cref="PlannedItems"/>); where
    /// warehouses supply one another, see <see cref="NetworkSafety"/>.
    /// </summary>
    /// <returns>The rows inserted and those updated.</returns>
    /// <param name="cargo">Which goods may never fly: their routes by air are none, as SmartMRP plans them.</param>
    public static (int New, int Changed) Update(
        ITableStore store, DateOnly asOf, SafetyParams? settings = null, ForecastParams? forecastSettings = null, CargoRules? cargo = null)
    {
        (int, int) counts = default;
        store.Step(() =>
        {
            using Sources source = new(store);
            using DataFrame stored = store.Read(Name, "ITEMNUM", "Warehouse", "RecommendedServiceLevel", "DynamicSafetyStock", "FinalSafetyStock", "SafetyCalcDate",
                nameof(ItemSafety.FloorSafetyStock), nameof(ItemSafety.FloorSource), nameof(ItemSafety.SafetySource));
            IQueryable<DemandClass> classes = source.Table(DemandTypeTable.Name).AsQueryable<DemandClass>();
            using DataFrame? echelons = source.Network.Count == 0 ? null
                : DemandClassification.Of(source.EchelonLines(), source.Replacements(), source.ItemMasters(), asOf).ToDataFrame();
            using DataFrame formula = echelons == null
                ? SafetyStock.Of(source.Lines(), source.Replacements(), classes, source.Costs(), PlannedItems(source, cargo), asOf, settings, forecastSettings, source.ServiceOverrides()).ToDataFrame()
                : NetworkSafety.Of(
                    source.Network, source.Lines(), source.EchelonLines(), source.Replacements(), classes, echelons.AsQueryable<DemandClass>(), source.Costs(), PlannedItems(source, cargo), asOf, settings, forecastSettings, source.ServiceOverrides());

            using DataFrame bare = NewProducts.Safeties(source, formula, asOf, (forecastSettings ?? new()).HorizonWeeks);
            // Each with its floor, and which of the two it is: the floor where it is above what was computed.
            using DataFrame computed = (
                from s in bare.AsQueryable<ItemSafety>()
                join f in source.Floors() on new { s.ITEMNUM, s.Warehouse } equals new { f.ITEMNUM, f.Warehouse } into floored
                from f in floored.DefaultIfEmpty()
                let floor = f == null || f.Source == "" ? (double?)null : f.Floor
                select new ItemSafety(
                    s.ITEMNUM, s.Warehouse, s.RecommendedServiceLevel, s.DynamicSafetyStock, s.FinalSafetyStock, s.SafetyCalcDate, floor, floor == null ? null : f!.Source,
                    floor != null && floor >= s.FinalSafetyStock && floor > s.DynamicSafetyStock ? ItemSafety.Floored : ItemSafety.Computed)).ToDataFrame();
            IQueryable<ItemSafety> table = stored.AsQueryable<ItemSafety>(), safeties = computed.AsQueryable<ItemSafety>();

            using DataFrame merged = table.Merge(safeties, t => new { t.ITEMNUM, t.Warehouse }, s => new { s.ITEMNUM, s.Warehouse })
                .WhenMatched(
                    (t, s) => t.RecommendedServiceLevel != s.RecommendedServiceLevel || t.DynamicSafetyStock != s.DynamicSafetyStock || t.FinalSafetyStock != s.FinalSafetyStock
                        || t.FloorSafetyStock != s.FloorSafetyStock || t.FloorSource != s.FloorSource || t.SafetySource != s.SafetySource,
                    then => then.Update())
                .WhenNotMatchedByTarget(then => then.Insert())
                .IncludeNulls() // a whole row's null is written too, not passed over
                .ToDataFrame(out MergeCounts merge); // inserted: new rows; updated: those the clause took, which differ
            counts = ((int)merge.Inserted, (int)merge.Updated);

            store.Overwrite(Name, merged);
        });
        return counts;
    }
}
