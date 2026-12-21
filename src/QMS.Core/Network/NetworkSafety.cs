using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;

namespace QMS.Core.Network;

/// <summary>An item a warehouse is supplied with from another, whose lead time for it is <paramref name="SourceDays"/> (null: not known).</summary>
public sealed record Supply(string ITEMNUM, string FromWarehouse, string ToWarehouse, long? SourceDays);

/// <summary>The safety stock of warehouses that supply one another (<see cref="SupplyLane"/>): what covers the same customers is held once, and where it does the most.</summary>
/// <remarks>
/// <para>
/// A warehouse's echelon is itself and all it supplies. Item by item, its safety stock lies in one of two ways. All or
/// nothing is borrowed from the guaranteed-service model of multi-echelon stock; the choice between them here is a rule of
/// thumb, checked by simulation, and no optimum:
/// </para>
/// <list type="bullet">
/// <item>Pooled: the source covers the demand of its whole echelon over its own lead time, less what the warehouses next below
/// hold of it (Clark and Scarf's echelon stock), but no less than its own customers need alone: a branch gives nothing back, so
/// what lies there cannot serve them. The branch covers the lane's lead time, and its wait where the source has run out,
/// <see cref="SafetyParams.SourceWait"/> of the source's lead time.</item>
/// <item>Through: the source covers its own customers only, and the branch the whole chain, the lane's lead time and the source's.</item>
/// </list>
/// <para>
/// Through where what the branch needs more for the longer time is clearly less (<see cref="Clearly"/>) than what the source needs
/// more for the branch's customers beside its own, or where the source keeps none for its own: so it is for goods the source's own customers hardly ask for, while those that sell at both stay pooled. Only from the head of a
/// chain to the one warehouse it supplies with the item: several share the source's stock, which the choice does not weigh.
/// </para>
/// <para>
/// An echelon is classified by the demand of all its customers: what is asked for too seldom at each warehouse to be kept may
/// not be in all. ITEM_DEMAND_TYPE stays that of a warehouse's own customers, which its forecast is made of.
/// </para>
/// <para>
/// A stock set by hand below is not taken off above: it is no part of what the formula covers.
/// </para>
/// </remarks>
public static class NetworkSafety
{
    /// <summary>
    /// Through only where it takes less than this share of what pooling takes. At an even choice nothing is gained, and the
    /// item would change sides from run to run, its transfers with it: by the arithmetic of the simulation of the test
    /// environment, the goods sold at both warehouses lie about 1, the long goods, sold at the branch, below 0.75.
    /// With no demand of the source's own the share is (√(lane + source) - √lane) / √source in weeks: 0.66 for 1 and 5.6, but
    /// 0.8 for a source of 20 weeks. Beyond that, goods go through only where the source keeps none for its own customers.
    /// </summary>
    public const double Clearly = 0.8;

    /// <param name="own">The demand of each warehouse's own customers.</param>
    /// <param name="echelon">The demand of each warehouse's customers and those of all it supplies (<see cref="Storage.Sources.EchelonLines"/>).</param>
    /// <param name="classes">The classification of each warehouse's own demand (ITEM_DEMAND_TYPE).</param>
    /// <param name="echelonClasses">That of <paramref name="echelon"/>.</param>
    /// <param name="items">The items with the lead times they are planned by.</param>
    /// <param name="services">The planners' target service levels by item, at each warehouse's own and its echelon's alike.</param>
    public static DataFrame Of(
        IReadOnlyList<SupplyLane> network, IQueryable<DemandLine> own, IQueryable<DemandLine> echelon, IQueryable<Replacement> replacements,
        IQueryable<DemandClass> classes, IQueryable<DemandClass> echelonClasses, IQueryable<ItemCost> costs, IQueryable<WarehouseItem> items, DateOnly asOf,
        SafetyParams? settings = null, ForecastParams? forecastSettings = null, IQueryable<ServiceOverride>? services = null)
    {
        double wait = (settings ?? new()).SourceWait;
        using DataFrame planned = items.ToDataFrame(), supplied = Supplies(planned.AsQueryable<WarehouseItem>(), network.AsPolarsQueryable()).ToDataFrame();
        IQueryable<WarehouseItem> kept = planned.AsQueryable<WarehouseItem>();
        IQueryable<Supply> supplies = supplied.AsQueryable<Supply>();
        DataFrame Echelon(IQueryable<WarehouseItem> leads) => SafetyStock.Of(echelon, replacements, echelonClasses, costs, leads, asOf, settings, forecastSettings, services).ToDataFrame();
        DataFrame Alone(IQueryable<WarehouseItem> leads) => SafetyStock.Of(own, replacements, classes, costs, leads, asOf, settings, forecastSettings, services).ToDataFrame();

        using DataFrame chosen = Choose();
        IQueryable<Supply> through = chosen.AsQueryable<Supply>();
        using DataFrame waiting = Waiting(kept, supplies, through, wait).ToDataFrame();
        IQueryable<WarehouseItem> leads = waiting.AsQueryable<WarehouseItem>();
        using DataFrame all = Echelon(leads), alone = Alone(leads);
        return Netted(all.AsQueryable<ItemSafety>(), alone.AsQueryable<ItemSafety>(), leads, supplies, through).ToDataFrame();

        DataFrame Choose()
        {
            using DataFrame longer = Waiting(kept, supplies, supplies, wait).ToDataFrame();
            using DataFrame lane = Echelon(kept), whole = Echelon(longer.AsQueryable<WarehouseItem>()), asked = Alone(kept);
            return Through(supplies, lane.AsQueryable<ItemSafety>(), whole.AsQueryable<ItemSafety>(), asked.AsQueryable<ItemSafety>()).ToDataFrame();
        }
    }

    /// <summary>The items that come to a warehouse from another that keeps them.</summary>
    public static IQueryable<Supply> Supplies(IQueryable<WarehouseItem> items, IQueryable<SupplyLane> lanes) =>
        from i in items
        join l in lanes on i.Warehouse equals l.ToWarehouse
        join s in items on new { i.ITEMNUM, Warehouse = l.FromWarehouse } equals new { s.ITEMNUM, s.Warehouse }
        select new Supply(i.ITEMNUM, l.FromWarehouse, i.Warehouse, s.WLEAD);

    /// <summary>
    /// The supplies whose safety stock lies at the warehouse supplied, for the whole chain. Its echelon's over the lane's lead
    /// time is <paramref name="lane"/>, over the source's too <paramref name="whole"/>; the source's echelon's is in
    /// <paramref name="lane"/> as well, its own customers' is <paramref name="own"/>.
    /// </summary>
    public static IQueryable<Supply> Through(IQueryable<Supply> supplies, IQueryable<ItemSafety> lane, IQueryable<ItemSafety> whole, IQueryable<ItemSafety> own)
    {
        var branches = supplies.GroupBy(s => new { s.ITEMNUM, s.FromWarehouse }).Select(g => new { g.Key.ITEMNUM, g.Key.FromWarehouse, Count = g.Count() });
        var fed = supplies.Select(s => new { s.ITEMNUM, s.ToWarehouse }).Distinct();
        return
            from s in supplies
            join n in branches on new { s.ITEMNUM, s.FromWarehouse } equals new { n.ITEMNUM, n.FromWarehouse }
            join u in fed on new { s.ITEMNUM, Warehouse = s.FromWarehouse } equals new { u.ITEMNUM, Warehouse = u.ToWarehouse } into above
            from u in above.DefaultIfEmpty()
            join w in whole on new { s.ITEMNUM, Warehouse = s.ToWarehouse } equals new { w.ITEMNUM, w.Warehouse }
            join l in lane on new { s.ITEMNUM, Warehouse = s.ToWarehouse } equals new { l.ITEMNUM, l.Warehouse }
            join e in lane on new { s.ITEMNUM, Warehouse = s.FromWarehouse } equals new { e.ITEMNUM, e.Warehouse }
            join o in own on new { s.ITEMNUM, Warehouse = s.FromWarehouse } equals new { o.ITEMNUM, o.Warehouse } into asked
            from o in asked.DefaultIfEmpty()
            let idle = o == null || o.RecommendedServiceLevel == null // by its own customers the source keeps none
            let alone = o == null ? 0 : o.DynamicSafetyStock
            where n.Count == 1 && u == null && s.SourceDays != null && w.RecommendedServiceLevel != null
                && (idle || w.DynamicSafetyStock - l.DynamicSafetyStock < Clearly * (e.DynamicSafetyStock - alone))
            select new Supply(s.ITEMNUM, s.FromWarehouse, s.ToWarehouse, s.SourceDays);
    }

    /// <summary>The items with their source's lead time in their own: all of it <paramref name="through"/>, else <paramref name="share"/>, the wait there; in whole days begun.</summary>
    public static IQueryable<WarehouseItem> Waiting(IQueryable<WarehouseItem> items, IQueryable<Supply> supplies, IQueryable<Supply> through, double share)
    {
        var sources =
            from s in supplies
            join t in through on new { s.ITEMNUM, s.FromWarehouse, s.ToWarehouse } equals new { t.ITEMNUM, t.FromWarehouse, t.ToWarehouse } into chosen
            from t in chosen.DefaultIfEmpty()
            let days = s.SourceDays ?? 0
            group t == null ? (long)Math.Ceiling(share * days) : days by new { s.ITEMNUM, s.ToWarehouse } into g
            select new { g.Key.ITEMNUM, g.Key.ToWarehouse, Days = g.Max() };
        return
            from i in items
            join s in sources on new { i.ITEMNUM, i.Warehouse } equals new { s.ITEMNUM, Warehouse = s.ToWarehouse } into supplied
            from s in supplied.DefaultIfEmpty()
            select new WarehouseItem(i.ITEMNUM, i.Warehouse, s == null ? i.WLEAD : i.WLEAD + s.Days, i.WSAFE);
    }

    /// <summary>
    /// Each echelon's safety stock (<paramref name="echelon"/>) less those of the warehouses next below, and no less than its own
    /// customers need (<paramref name="own"/>): that alone where the goods go <paramref name="through"/>.
    /// </summary>
    public static IQueryable<ItemSafety> Netted(
        IQueryable<ItemSafety> echelon, IQueryable<ItemSafety> own, IQueryable<WarehouseItem> items, IQueryable<Supply> supplies, IQueryable<Supply> through)
    {
        var below =
            from e in echelon
            join s in supplies on new { e.ITEMNUM, e.Warehouse } equals new { s.ITEMNUM, Warehouse = s.ToWarehouse }
            group e.DynamicSafetyStock by new { e.ITEMNUM, Warehouse = s.FromWarehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Held = g.Sum() };
        return
            from e in echelon
            join b in below on new { e.ITEMNUM, e.Warehouse } equals new { b.ITEMNUM, b.Warehouse } into supplied
            from b in supplied.DefaultIfEmpty()
            join t in through on new { e.ITEMNUM, e.Warehouse } equals new { t.ITEMNUM, Warehouse = t.FromWarehouse } into passed
            from t in passed.DefaultIfEmpty()
            join o in own on new { e.ITEMNUM, e.Warehouse } equals new { o.ITEMNUM, o.Warehouse } into asked
            from o in asked.DefaultIfEmpty()
            join i in items on new { e.ITEMNUM, e.Warehouse } equals new { i.ITEMNUM, i.Warehouse } into kept
            from i in kept.DefaultIfEmpty()
            let least = o == null ? 0 : o.DynamicSafetyStock
            let rest = t != null ? least : Math.Round(Math.Max(e.DynamicSafetyStock - (b == null ? 0 : b.Held), least) * 100) / 100
            orderby e.ITEMNUM, e.Warehouse
            select new ItemSafety(
                e.ITEMNUM, e.Warehouse, t == null ? e.RecommendedServiceLevel : o == null ? null : o.RecommendedServiceLevel,
                b == null ? e.DynamicSafetyStock : rest,
                b == null ? e.FinalSafetyStock : Math.Max(rest, (double)(i == null ? 0 : i.WSAFE ?? 0)),
                e.SafetyCalcDate);
    }
}
