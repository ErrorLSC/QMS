using Polars.CSharp;
using Polars.CSharp.Linq;

namespace QMS.Core.Demand;

/// <summary>An item's standard cost, from IIM.</summary>
public sealed record ItemCost(string ITEMNUM, double? ISCST);

/// <summary>An item's lead time in days and its safety stock set by hand, from IWI.</summary>
public sealed record WarehouseItem(string ITEMNUM, string Warehouse, long? WLEAD, long? WSAFE);

/// <summary>A row of ITEM_SAFETY. The service level is null where no safety stock is computed.</summary>
public sealed record ItemSafety(
    string ITEMNUM, string Warehouse, double? RecommendedServiceLevel, double DynamicSafetyStock, double FinalSafetyStock, DateOnly SafetyCalcDate);

/// <summary>The settings of the safety stock, by default those of forecast_params.yaml.</summary>
public sealed record SafetyParams
{
    /// <summary>An item's demand is capped at this quantile of its weeks, as for the classification.</summary>
    public double CapQuantile { get; init; } = 0.95;

    /// <summary>The smoothing of Croston's method for intermittent demand.</summary>
    public double IntermittentAlpha { get; init; } = 0.1;

    /// <summary>The lead time, in days, at which the service level stops rising with it.</summary>
    public int MaxLeadTime { get; init; } = 360;

    public double MinServiceLevel { get; init; } = 0.85;
    public double MaxServiceLevel { get; init; } = 0.95;
}

public static class SafetyStock
{
    private sealed record ServiceZ(int Key, double Z);

    private const int ServiceSteps = 10_000; // a service level is rounded to four places

    /// <summary>
    /// The safety stock of each classified item and warehouse that has an order up to <paramref name="asOf"/>, by the
    /// method of its demand type, and never less than the one set by hand.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The service level rises from the least to the most with the deviation of the demand (its CV) and the lead time, and
    /// falls with the cost: the sigmoid of CV × log(1 + lead time) / log(1 + max lead time) / log(1 + cost). As that is
    /// never below 0, the service level is at least halfway; an item without cost, lead time or a finite CV has the
    /// least. Z is its normal quantile. The deviations are those of the capped weekly demand, unweighted.
    /// </para>
    /// <list type="bullet">
    /// <item>Single, New, Dormant and Inactive items, and any other type: none, the stock set by hand.</item>
    /// <item>Steady and Seasonal: Z times the deviation of the weeks.</item>
    /// <item>Trended: that times the square root of the lead time in weeks.</item>
    /// <item>Intermittent: Z times the deviation of the demands, times the square root of the lead time over Croston's
    /// smoothed interval; with fewer than two demands, or demands all alike, the deviation of the weeks instead.</item>
    /// <item>Burst: none.</item>
    /// </list>
    /// <para>
    /// Python meant to take Steady, Seasonal, Trended and Burst stock from the forecast, but handed over its whole table
    /// in place of the item's forecast, so read none; this is what it then computed. DynamicSafetyStock is rounded to
    /// cents; FinalSafetyStock is the larger of it and the stock set by hand, for intermittent demand of it unrounded.
    /// </para>
    /// </remarks>
    public static IQueryable<ItemSafety> Of(
        IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, IQueryable<DemandClass> classes, IQueryable<ItemCost> costs,
        IQueryable<WarehouseItem> warehouseItems, DateOnly asOf, SafetyParams? settings = null)
    {
        SafetyParams p = settings ?? new();
        // As Python: a range it cannot use is that of the defaults, with no more than 0.99.
        (double least, double most) = p.MaxServiceLevel <= p.MinServiceLevel || p.MaxServiceLevel > 0.99 ? (0.85, 0.99) : (p.MinServiceLevel, p.MaxServiceLevel);
        double alpha = p.IntermittentAlpha, maxLead = Math.Log(1 + p.MaxLeadTime);

        IQueryable<ServiceZ> zs = Enumerable.Range((int)Math.Round(least * ServiceSteps), (int)Math.Round((most - least) * ServiceSteps) + 1)
            .Select(key => new ServiceZ(key, Normal.Quantile((double)key / ServiceSteps))).AsPolarsQueryable();

        IQueryable<DemandWeek> capped = WeeklyDemand.Capped(WeeklyDemand.Of(lines, replacements, asOf), p.CapQuantile);

        var spreads =
            from w in capped
            let key = new { w.ITEMNUM, w.Warehouse }
            group new { Deviation = w.Quantity.Std().Over(key) } by key into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Weeks = g.Count(), Deviation = g.Max(x => x.Deviation) };

        var ordered = lines.Where(l => l.LODTE <= asOf).Select(l => new { l.ITEMNUM, l.Warehouse }).Distinct();

        var scored =
            from c in classes
            join o in ordered on new { c.ITEMNUM, c.Warehouse } equals new { o.ITEMNUM, o.Warehouse }
            join w in warehouseItems on new { c.ITEMNUM, c.Warehouse } equals new { w.ITEMNUM, w.Warehouse } into stocked
            from w in stocked.DefaultIfEmpty()
            join i in costs on c.ITEMNUM equals i.ITEMNUM into costed
            from i in costed.DefaultIfEmpty()
            join s in spreads on new { c.ITEMNUM, c.Warehouse } equals new { s.ITEMNUM, s.Warehouse } into spread
            from s in spread.DefaultIfEmpty()
            join f in Croston.Of(capped, alpha) on new { c.ITEMNUM, c.Warehouse } equals new { f.ITEMNUM, f.Warehouse } into fitted
            from f in fitted.DefaultIfEmpty()
            let lead = w == null ? null : (double?)w.WLEAD
            let cost = i == null ? null : i.ISCST
            // Null without a CV, infinite or NaN without a cost.
            let score = c.CV * (Math.Log(1 + (lead ?? 0)) / maxLead) / Math.Log(1 + (cost ?? 0))
            let service = lead == null || cost == null || !double.IsFinite(score ?? double.NaN)
                ? least
                : least + (most - least) / (1 + Math.Exp(-(score ?? 0)))
            select new
            {
                c.ITEMNUM,
                c.Warehouse,
                Method = c.DemandType == "Single Demand" || c.DemandType == "New Item" || c.ActivityLevel == "Dormant" || c.ActivityLevel == "Inactive" ? null
                    : c.DemandType == "Steady Demand" || c.DemandType == "Seasonal Demand" || c.DemandType == "Trended Demand"
                        || c.DemandType == "Intermittent Demand" || c.DemandType == "Burst Demand" ? c.DemandType
                    : null,
                ServiceKey = (int)Math.Round(service * ServiceSteps),
                LeadWeeks = Math.Max(1, Math.Ceiling((lead == null || lead == 0 ? 7 : lead.Value) / 7)),
                Manual = (double)(w == null ? 0 : w.WSAFE ?? 0),
                Weeks = s == null ? 0 : s.Weeks,
                Deviation = s == null ? 0 : s.Deviation ?? 0,
                Demands = f == null ? 0 : f.Demands,
                SizeDeviation = f == null ? 0 : f.SizeDeviation ?? 0,
                Interval = f == null ? 1 : f.Interval,
            };

        return
            from r in scored
            join z in zs on r.ServiceKey equals z.Key
            let byDemands = r.Demands > 1 ? z.Z * r.SizeDeviation * Math.Sqrt(r.LeadWeeks / r.Interval) : 0
            let intermittent = r.Weeks == 0 ? 0
                : byDemands != 0 ? byDemands
                : r.Weeks > 1 ? Math.Round(z.Z * r.Deviation * Math.Sqrt(r.LeadWeeks / Math.Max(r.Interval, 1)) * 100) / 100
                : 0
            let dynamic = r.Method == "Steady Demand" || r.Method == "Seasonal Demand" ? Math.Round(z.Z * r.Deviation * 100) / 100
                : r.Method == "Trended Demand" ? Math.Round(z.Z * r.Deviation * Math.Sqrt(r.LeadWeeks) * 100) / 100
                : r.Method == "Intermittent Demand" ? intermittent
                : 0
            let rounded = Math.Round(dynamic * 100) / 100
            orderby r.ITEMNUM, r.Warehouse
            select new ItemSafety(
                r.ITEMNUM,
                r.Warehouse,
                r.Method == null ? null : (double)r.ServiceKey / ServiceSteps,
                rounded,
                Math.Max(r.Method == "Intermittent Demand" ? dynamic : rounded, r.Manual),
                asOf);
    }
}
