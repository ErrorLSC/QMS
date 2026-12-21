using Polars.CSharp;
using Polars.CSharp.Linq;

namespace QMS.Core.Demand;

/// <summary>An item's standard cost, from IIM.</summary>
public sealed record ItemCost(string ITEMNUM, double? ISCST);

/// <summary>An item's safety stock floor (<see cref="Storage.Sources.Floors"/>) and where it comes from: a planner's, the ERP's, or none ("").</summary>
public sealed record SafetyFloor(string ITEMNUM, string Warehouse, double Floor, string Source)
{
    public const string Planner = "planner", Erp = "erp";
}

/// <summary>An item's lead time in days and its safety stock set by hand, from IWI.</summary>
public sealed record WarehouseItem(string ITEMNUM, string Warehouse, long? WLEAD, long? WSAFE);

/// <summary>
/// A row of ITEM_SAFETY. The service level is null where no safety stock is computed. <paramref name="FloorSafetyStock"/>
/// is the floor (<see cref="SafetyFloor"/>), from <paramref name="FloorSource"/>; <paramref name="SafetySource"/> says
/// whether the final safety stock is the one computed or the floor (<see cref="Computed"/>, <see cref="Floored"/>).
/// </summary>
public sealed record ItemSafety(
    string ITEMNUM, string Warehouse, double? RecommendedServiceLevel, double DynamicSafetyStock, double FinalSafetyStock, DateOnly SafetyCalcDate,
    double? FloorSafetyStock = null, string? FloorSource = null, string? SafetySource = null)
{
    public const string Computed = "computed", Floored = "floor";
}

/// <summary>An item's target service level set by a planner (<see cref="Scenarios.Overlays.ItemService"/>), a share.</summary>
public sealed record ServiceOverride(string ITEMNUM, string Warehouse, double Level);

/// <summary>The settings of the safety stock, by default those of forecast_params.yaml.</summary>
public sealed record SafetyParams
{
    /// <summary>An item's demand is capped at this quantile of its weeks, as for the classification.</summary>
    public double CapQuantile { get; init; } = 0.95;

    /// <summary>The smoothing of Croston's method for intermittent demand.</summary>
    public double IntermittentAlpha { get; init; } = 0.1;

    /// <summary>The lead time, in days, at which the service level stops rising with it.</summary>
    public int MaxLeadTime { get; init; } = 360;

    /// <summary>
    /// The safety stock of the formula times this: what the backtest found the formula short of the service level aimed
    /// at (`qms backtest ... --compare safety`). 1, the default, is the formula as it is, and Python's: with intermittent
    /// demand by the deviation of its weeks, it covers as often as it aims to at the cuts of 2025. It is not fitted: over
    /// all cuts 0.7 to 0.8 is enough, but what the cuts of 2024 ask for falls short at those of 2025. (1.2 was fitted to
    /// intermittent demand's own formula.)
    /// </summary>
    public double Scale { get; init; } = 1;

    /// <summary>
    /// Methods in place of the demand types' own, by type (a type's method is that type's formula, below): trended demand
    /// by steady demand's, the deviation of the weeks, which goes with its forecast, the weighted mean (see
    /// <see cref="ForecastParams.MethodsByType"/>), and covered as often with as little stock as any other in the backtest
    /// (`qms backtest ... --compare trended`); intermittent demand by it too, as its own formula takes the deviation of
    /// the demands' sizes and leaves out whether a week has demand at all. The deviation of the weeks, those without demand
    /// among them, holds both, and covers as often with less stock (`--compare safety`). Empty for each type's own, as
    /// Python.
    /// </summary>
    public IReadOnlyDictionary<string, string> MethodsByType { get; init; } = new Dictionary<string, string>
    {
        ["Trended Demand"] = "Steady Demand",
        ["Intermittent Demand"] = "Steady Demand",
    };

    /// <summary>
    /// The share of its source's lead time a warehouse supplied by another waits for goods its source has run out of, beside
    /// the lane's own, where the safety stock is pooled there (<see cref="Network.NetworkSafety"/>). Not fitted: in a simulation of the test environment's two
    /// warehouses, orders waited 0.3 weeks on average at a source with a lead time of 5.6 (parts), 0.5 at one of 7.2 (long
    /// goods). The safety stock counts weeks begun, so it goes by steps: a lane of 3 days stays a week, one of 6 becomes two.
    /// </summary>
    public double SourceWait { get; init; } = 0.1;

    public double MinServiceLevel { get; init; } = 0.85;
    public double MaxServiceLevel { get; init; } = 0.95;

    /// <summary>
    /// The target service levels by class of variability and value ([safety.service_levels]), in place of the score
    /// between <see cref="MinServiceLevel"/> and <see cref="MaxServiceLevel"/>; null (the default) for the score.
    /// </summary>
    public ServiceMatrix? Matrix { get; init; }

    /// <summary>
    /// The factors a manager adopted from the backtest (<see cref="SafetyCalibration"/>), by demand type and lead-time band,
    /// on top of <see cref="Scale"/>: a group not listed has 1. Kept in the planners' file, not the settings.
    /// </summary>
    public IReadOnlyList<GroupFactor> Calibration { get; init; } = [];
}

public static class SafetyStock
{
    /// <summary>The demand types that have a formula of their own: the methods <see cref="SafetyParams.MethodsByType"/> may name.</summary>
    public static readonly IReadOnlyList<string> Formulas = ["Steady Demand", "Seasonal Demand", "Trended Demand", "Intermittent Demand", "Burst Demand"];

    private sealed record ServiceZ(int Key, double Z);

    private sealed record TypeMethod(string DemandType, string Method);

    private sealed record Target(string ITEMNUM, string Warehouse, double Level);

    private sealed record CellLevel(string Cell, double Level);

    private const int ServiceSteps = 10_000; // a service level is rounded to four places

    /// <summary>
    /// The safety stock of each classified item and warehouse that has an order up to <paramref name="asOf"/>, by the
    /// method of its demand type and the forecast of <see cref="DemandForecast"/>, and never less than the one set by hand.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The stock of the formula is times <see cref="SafetyParams.Scale"/> and the factor of its demand type and lead-time
    /// band (<see cref="SafetyParams.Calibration"/>).
    /// A planner's level for the item (<paramref name="services"/>) comes first; then, by <see cref="SafetyParams.Matrix"/>,
    /// the service level is that of the item's cell (<see cref="ServiceClasses"/>).
    /// Without it, the service level runs from the least to the most with the score CV × log(1 + lead time) / log(1 + max lead time)
    /// / log(1 + cost), as 2 × sigmoid(score) - 1: it rises with the deviation of the demand (its CV) and the lead time,
    /// falls with the cost, and is the least for a score of 0 and for an item without cost, lead time or a finite CV. Z
    /// is its normal quantile. The deviations are sample deviations of the capped weekly demand, unweighted, or of the
    /// forecast; the lead time counts in whole weeks, one at least.
    /// </para>
    /// <list type="bullet">
    /// <item>Single, New, Dormant and Inactive items, and any other type: none, the stock set by hand.</item>
    /// <item>Steady and Seasonal: Z times the deviation of the weeks, times the square root of the lead time.</item>
    /// <item>Trended, by its own formula (by default Steady's, <see cref="SafetyParams.MethodsByType"/>): Z times the deviation of the weeks from their trend line, times the square root of the lead time.</item>
    /// <item>Intermittent, by its own formula (by default Steady's): Z times the deviation of the demands, times the square root of the lead time over Croston's
    /// smoothed interval; with fewer than two demands, or demands all alike, the deviation of the weeks instead.</item>
    /// <item>Burst: 0.8 times the highest forecast over the lead time.</item>
    /// </list>
    /// <para>
    /// DynamicSafetyStock is rounded to cents; FinalSafetyStock is the larger of it and the stock set by hand, by the
    /// intermittent formula of it unrounded.
    /// </para>
    /// <para>
    /// The Python version differed in four things. For Steady and Seasonal demand it took the deviation of the
    /// forecast's own weeks over the lead time (twice that, seasonal), the deviation of the weeks where it did not vary,
    /// and did not scale it with the lead time: the stock of a twelve-week lead time was that of one week. The backtest
    /// showed it: coverage 81 % (Steady) and 63 % (Seasonal) against 85 % aimed at. Its service level was the least plus the sigmoid times the range, and
    /// so never below halfway unless data were missing. It handed its whole forecast table to each item in place of the
    /// item's forecast, so read none: Seasonal took the deviation of the weeks, Trended the deviation of the weeks (not
    /// from the line), and Burst stock was 0. And it meant Trended to take the deviation of its own forecast from a line,
    /// which a straight forecast does not have.
    /// </para>
    /// </remarks>
    public static IQueryable<ItemSafety> Of(
        IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, IQueryable<DemandClass> classes, IQueryable<ItemCost> costs,
        IQueryable<WarehouseItem> warehouseItems, DateOnly asOf, SafetyParams? settings = null, ForecastParams? forecastSettings = null,
        IQueryable<ServiceOverride>? services = null)
    {
        SafetyParams p = settings ?? new();
        IQueryable<ServiceOverride> set = services ?? Array.Empty<ServiceOverride>().AsPolarsQueryable();
        // As Python: a range it cannot use is that of the defaults, with no more than 0.99.
        (double least, double most) = p.MaxServiceLevel <= p.MinServiceLevel || p.MaxServiceLevel > 0.99 ? (0.85, 0.99) : (p.MinServiceLevel, p.MaxServiceLevel);
        double alpha = p.IntermittentAlpha, maxLead = Math.Log(1 + p.MaxLeadTime), scale = p.Scale;

        // By the matrix, each classified item's level is its cell's: an item without a target takes the score's.
        IQueryable<Target> targets = p.Matrix == null ? Array.Empty<Target>().AsPolarsQueryable()
            : from c in ServiceClasses.Of(lines, replacements, classes, costs, asOf, p.Matrix)
              join l in p.Matrix.Cells().Select(c => new CellLevel(c.Cell, c.Level)).AsPolarsQueryable() on c.Cell equals l.Cell
              select new Target(c.ITEMNUM, c.Warehouse, l.Level);
        // Every level that may be aimed at has its Z: the score's, the matrix's, and a planner's of any item.
        double lowest = Math.Min(least, Scenarios.Overlays.LeastService / 100.0), highest = Math.Max(most, Scenarios.Overlays.MostService / 100.0);
        if (p.Matrix != null) (lowest, highest) = (Math.Min(lowest, p.Matrix.Cells().Min(c => c.Level)), Math.Max(highest, p.Matrix.Cells().Max(c => c.Level)));
        IQueryable<ServiceZ> zs = Enumerable.Range((int)Math.Round(lowest * ServiceSteps), (int)Math.Round((highest - lowest) * ServiceSteps) + 1)
            .Select(key => new ServiceZ(key, Normal.Quantile((double)key / ServiceSteps))).AsPolarsQueryable();

        IQueryable<DemandWeek> capped = WeeklyDemand.Capped(WeeklyDemand.Of(lines, replacements, asOf), p.CapQuantile);

        var spreads =
            from w in capped
            let key = new { w.ITEMNUM, w.Warehouse }
            group new { Deviation = w.Quantity.Std().Over(key) } by key into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Weeks = g.Count(), Deviation = g.Max(x => x.Deviation) };

        var ordered = lines.Where(l => l.Date <= asOf).Select(l => new { l.ITEMNUM, l.Warehouse }).Distinct();

        IQueryable<TypeMethod> instead = p.MethodsByType.Select(m => new TypeMethod(m.Key, m.Value)).AsPolarsQueryable();

        var scored =
            from c in classes
            join m in instead on c.DemandType equals m.DemandType into mapped
            from m in mapped.DefaultIfEmpty()
            let own = m == null ? c.DemandType : m.Method
            join o in ordered on new { c.ITEMNUM, c.Warehouse } equals new { o.ITEMNUM, o.Warehouse }
            join w in warehouseItems on new { c.ITEMNUM, c.Warehouse } equals new { w.ITEMNUM, w.Warehouse } into stocked
            from w in stocked.DefaultIfEmpty()
            join i in costs on c.ITEMNUM equals i.ITEMNUM into costed
            from i in costed.DefaultIfEmpty()
            join s in spreads on new { c.ITEMNUM, c.Warehouse } equals new { s.ITEMNUM, s.Warehouse } into spread
            from s in spread.DefaultIfEmpty()
            join f in Croston.Of(capped, alpha) on new { c.ITEMNUM, c.Warehouse } equals new { f.ITEMNUM, f.Warehouse } into fitted
            from f in fitted.DefaultIfEmpty()
            join t in TrendLine.Of(capped) on new { c.ITEMNUM, c.Warehouse } equals new { t.ITEMNUM, t.Warehouse } into trended
            from t in trended.DefaultIfEmpty()
            join a in targets on new { c.ITEMNUM, c.Warehouse } equals new { a.ITEMNUM, a.Warehouse } into aimed
            from a in aimed.DefaultIfEmpty()
            join h in set on new { c.ITEMNUM, c.Warehouse } equals new { h.ITEMNUM, h.Warehouse } into overridden
            from h in overridden.DefaultIfEmpty()
            let lead = w == null ? null : (double?)w.WLEAD
            let cost = i == null ? null : i.ISCST
            // Null without a CV, infinite or NaN without a cost.
            let score = c.CV * (Math.Log(1 + (lead ?? 0)) / maxLead) / Math.Log(1 + (cost ?? 0))
            let service = h != null ? h.Level
                : a != null ? a.Level
                : lead == null || cost == null || !double.IsFinite(score ?? double.NaN) ? least
                : least + (most - least) * (2 / (1 + Math.Exp(-(score ?? 0))) - 1)
            select new
            {
                c.ITEMNUM,
                c.Warehouse,
                c.DemandType,
                Method = c.DemandType == "Single Demand" || c.DemandType == "New Item" || c.ActivityLevel == "Dormant" || c.ActivityLevel == "Inactive" ? null
                    : own == "Steady Demand" || own == "Seasonal Demand" || own == "Trended Demand"
                        || own == "Intermittent Demand" || own == "Burst Demand" ? own
                    : null,
                ServiceKey = (int)Math.Round(service * ServiceSteps),
                // No lead time (no route to take): no lead time to cover, no dynamic safety stock; a lead of 0 days is a week begun.
                LeadWeeks = lead == null ? 0 : Math.Max(1, Math.Ceiling((lead == 0 ? 7 : lead.Value) / 7)),
                Manual = (double)(w == null ? 0 : w.WSAFE ?? 0),
                Weeks = s == null ? 0 : s.Weeks,
                Deviation = s == null ? 0 : s.Deviation ?? 0,
                Demands = f == null ? 0 : f.Demands,
                SizeDeviation = f == null ? 0 : f.SizeDeviation ?? 0,
                Interval = f == null ? 1 : f.Interval,
                FromTrend = t == null ? 0 : t.Deviation ?? 0,
            };

        // The highest forecast over the lead time, for burst demand.
        IQueryable<DemandKind> kinds = classes.Select(c => new DemandKind(c.ITEMNUM, c.Warehouse, c.DemandType, c.ActivityLevel));
        var windows =
            from w in DemandForecast.Weeks(lines, replacements, kinds, asOf, forecastSettings)
            join r in scored on new { w.ITEMNUM, w.Warehouse } equals new { r.ITEMNUM, r.Warehouse }
            where w.Step <= r.LeadWeeks
            group w.Quantity ?? 0 by new { w.ITEMNUM, w.Warehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Highest = g.Max() };

        IQueryable<GroupFactor> factors = p.Calibration.AsPolarsQueryable();
        return
            from r in scored
            join z in zs on r.ServiceKey equals z.Key
            join v in windows on new { r.ITEMNUM, r.Warehouse } equals new { v.ITEMNUM, v.Warehouse } into windowed
            from v in windowed.DefaultIfEmpty()
            join g in factors on new { r.DemandType, Band = r.LeadWeeks <= 4 ? "1-4" : r.LeadWeeks <= 8 ? "5-8" : "9+" } equals new { g.DemandType, Band = g.LeadBand } into calibrated
            from g in calibrated.DefaultIfEmpty()
            let byDemands = r.Demands > 1 ? z.Z * r.SizeDeviation * Math.Sqrt(r.LeadWeeks / r.Interval) : 0
            let intermittent = r.Weeks == 0 ? 0
                : byDemands != 0 ? byDemands
                : r.Weeks > 1 ? Math.Round(z.Z * r.Deviation * Math.Sqrt(r.LeadWeeks / Math.Max(r.Interval, 1)) * 100) / 100
                : 0
            let dynamic = r.Method == "Steady Demand" || r.Method == "Seasonal Demand" ? Math.Round(z.Z * r.Deviation * Math.Sqrt(r.LeadWeeks) * 100) / 100
                : r.Method == "Trended Demand" ? Math.Round(z.Z * (r.FromTrend != 0 ? r.FromTrend : r.Deviation) * Math.Sqrt(r.LeadWeeks) * 100) / 100
                : r.Method == "Intermittent Demand" ? intermittent
                : r.Method == "Burst Demand" ? Math.Round((v == null ? 0 : v.Highest) * 0.8 * 100) / 100
                : 0
            let scaled = dynamic * scale * (g == null ? 1 : g.Factor)
            let rounded = Math.Round(scaled * 100) / 100
            orderby r.ITEMNUM, r.Warehouse
            select new ItemSafety(
                r.ITEMNUM,
                r.Warehouse,
                r.Method == null ? null : (double)r.ServiceKey / ServiceSteps,
                rounded,
                Math.Max(r.Method == "Intermittent Demand" ? scaled : rounded, r.Manual),
                asOf);
    }
}
