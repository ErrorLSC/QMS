using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;

namespace QMS.Core.Network;

/// <summary>The safety stock of warehouses that supply one another (<see cref="SupplyLane"/>): what covers the same customers is held once.</summary>
/// <remarks>
/// <para>
/// A warehouse's echelon is itself and all it supplies. The safety stock of an echelon covers the demand of all its customers
/// over the lead time of the warehouse at its head; what the warehouses next below hold of it is part of it, and only the
/// rest lies at the head (Clark and Scarf's echelon stock). But a branch gives nothing back: what lies there cannot serve the
/// head's own customers, so the head never holds less than they need alone.
/// </para>
/// <para>
/// A warehouse supplied by another waits where that one has run out: its own lead time is the lane's and
/// <see cref="SafetyParams.SourceWait"/> of its source's.
/// </para>
/// <para>
/// A stock set by hand below is not taken off above: it is no part of what the formula covers.
/// </para>
/// </remarks>
public static class NetworkSafety
{
    /// <param name="own">The demand of each warehouse's own customers.</param>
    /// <param name="echelon">The demand of each warehouse's customers and those of all it supplies (<see cref="Storage.Sources.EchelonLines"/>).</param>
    /// <param name="items">The items with the lead times they are planned by.</param>
    public static DataFrame Of(
        IReadOnlyList<SupplyLane> network, IQueryable<DemandLine> own, IQueryable<DemandLine> echelon, IQueryable<Replacement> replacements,
        IQueryable<DemandClass> classes, IQueryable<ItemCost> costs, IQueryable<WarehouseItem> items, DateOnly asOf, SafetyParams? settings = null,
        ForecastParams? forecastSettings = null)
    {
        IQueryable<SupplyLane> lanes = network.AsPolarsQueryable();
        using DataFrame planned = items.ToDataFrame();
        using DataFrame waiting = Waiting(planned.AsQueryable<WarehouseItem>(), lanes, (settings ?? new()).SourceWait).ToDataFrame();
        IQueryable<WarehouseItem> leads = waiting.AsQueryable<WarehouseItem>();
        using DataFrame all = SafetyStock.Of(echelon, replacements, classes, costs, leads, asOf, settings, forecastSettings).ToDataFrame();
        using DataFrame alone = SafetyStock.Of(own, replacements, classes, costs, leads, asOf, settings, forecastSettings).ToDataFrame();
        return Netted(all.AsQueryable<ItemSafety>(), alone.AsQueryable<ItemSafety>(), leads, lanes).ToDataFrame();
    }

    /// <summary>The items with the wait at their source in their lead times: <paramref name="share"/> of the source's, in whole days begun.</summary>
    public static IQueryable<WarehouseItem> Waiting(IQueryable<WarehouseItem> items, IQueryable<SupplyLane> lanes, double share)
    {
        var sources =
            from i in items
            join l in lanes on i.Warehouse equals l.ToWarehouse
            join s in items on new { i.ITEMNUM, Warehouse = l.FromWarehouse } equals new { s.ITEMNUM, s.Warehouse }
            group s.WLEAD ?? 0 by new { i.ITEMNUM, i.Warehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Days = g.Max() };
        return
            from i in items
            join s in sources on new { i.ITEMNUM, i.Warehouse } equals new { s.ITEMNUM, s.Warehouse } into supplied
            from s in supplied.DefaultIfEmpty()
            select new WarehouseItem(i.ITEMNUM, i.Warehouse, s == null ? i.WLEAD : i.WLEAD + (long)Math.Ceiling(share * s.Days), i.WSAFE);
    }

    /// <summary>Each echelon's safety stock (<paramref name="echelon"/>) less those of the warehouses next below, and no less than its own customers need (<paramref name="own"/>).</summary>
    public static IQueryable<ItemSafety> Netted(
        IQueryable<ItemSafety> echelon, IQueryable<ItemSafety> own, IQueryable<WarehouseItem> items, IQueryable<SupplyLane> lanes)
    {
        var below =
            from e in echelon
            join l in lanes on e.Warehouse equals l.ToWarehouse
            join s in items on new { e.ITEMNUM, Warehouse = l.FromWarehouse } equals new { s.ITEMNUM, s.Warehouse }
            group e.DynamicSafetyStock by new { e.ITEMNUM, Warehouse = l.FromWarehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Held = g.Sum() };
        return
            from e in echelon
            join b in below on new { e.ITEMNUM, e.Warehouse } equals new { b.ITEMNUM, b.Warehouse } into supplies
            from b in supplies.DefaultIfEmpty()
            join o in own on new { e.ITEMNUM, e.Warehouse } equals new { o.ITEMNUM, o.Warehouse } into asked
            from o in asked.DefaultIfEmpty()
            join i in items on new { e.ITEMNUM, e.Warehouse } equals new { i.ITEMNUM, i.Warehouse } into kept
            from i in kept.DefaultIfEmpty()
            let least = o == null ? 0 : o.DynamicSafetyStock
            let rest = Math.Round(Math.Max(e.DynamicSafetyStock - (b == null ? 0 : b.Held), least) * 100) / 100
            orderby e.ITEMNUM, e.Warehouse
            select new ItemSafety(
                e.ITEMNUM, e.Warehouse, e.RecommendedServiceLevel,
                b == null ? e.DynamicSafetyStock : rest,
                b == null ? e.FinalSafetyStock : Math.Max(rest, (double)(i == null ? 0 : i.WSAFE ?? 0)),
                e.SafetyCalcDate);
    }
}
