using Polars.CSharp;
using Polars.CSharp.Linq;

namespace QMS.Core.Demand;

/// <summary>An item's master data, from IIM, as far as the classification needs it.</summary>
public sealed record ItemMaster(string ITEMNUM, string? RPFLAG);

/// <summary>A row of ITEM_DEMAND_TYPE. <paramref name="CV"/> is infinite where the capped demand is zero throughout.</summary>
public sealed record DemandClass(
    string ITEMNUM, string Warehouse, string DemandType, long WeeksWithDemand, double ZeroRatio, double? CV,
    double? TrendSlope, double? SeasonalStrength, string ActivityLevel, DateOnly ClassifyDate);

/// <summary>The thresholds of the classification, by default those of forecast_params.yaml.</summary>
public sealed record ClassifierParams
{
    /// <summary>A week's weight is this, to the power of the weeks since.</summary>
    public double DecayFactor { get; init; } = 0.9;

    /// <summary>An item's demand is capped at this quantile of its weeks.</summary>
    public double CapQuantile { get; init; } = 0.95;

    public int NewItemWeeks { get; init; } = 8;
    public double SingleZeroRatio { get; init; } = 0.95;
    public double SingleRecentDemand { get; init; } = 0;
    public double IntermittentZeroRatio { get; init; } = 0.7;
    public double SteadyCV { get; init; } = 1.0;
    public double SteadyMinWeeksRatio { get; init; } = 0.25;
    public double SteadyMaxZeroRatio { get; init; } = 0.6;
    /// <summary>Demand is trended if its trend changes by more than this each week, and by more than <see cref="TrendMeanRatio"/> of its mean.</summary>
    public double TrendSlope { get; init; } = 0.3;

    public double TrendMeanRatio { get; init; } = 0.05;

    /// <summary>Demand is seasonal if its seasonal strength is more than this, and more than <see cref="SeasonalDeviationRatio"/> of its deviation.</summary>
    public double SeasonalStrength { get; init; } = 0.5;

    public double SeasonalDeviationRatio { get; init; } = 0.4;
    public double BurstCV { get; init; } = 1.5;
    public double BurstMaxZeroRatio { get; init; } = 0.3;
    public double BurstMultiplier { get; init; } = 3.0;
    public int BurstTailWeeks { get; init; } = 4;
    public int BurstMeanWeeks { get; init; } = 12;

    public int RecentWeeks { get; init; } = 12;
    public double DormantZeroRatio { get; init; } = 0.95;
    public double InactiveZeroRatio { get; init; } = 0.8;
    public int InactiveRecentWeeksWithDemand { get; init; } = 2;
    public double OccasionalZeroRatio { get; init; } = 0.6;
}

public static class DemandClassification
{
    /// <summary>Classifies every item and warehouse that has an order up to <paramref name="asOf"/>.</summary>
    /// <remarks>
    /// An item is Replaced if its master data say so, or if its demand counts for its replacement. Demand is capped
    /// before anything is counted: an item ordered in fewer than one week of twenty has no week with demand left. Trend and
    /// seasonality, see <see cref="DemandPatterns"/>, are those of the capped demand, unweighted, and null for less than 8
    /// weeks. The Python version meant to compute them too, but always failed to, and so stored null and found no item
    /// Trended or Seasonal.
    /// </remarks>
    public static IQueryable<DemandClass> Of(
        IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, IQueryable<ItemMaster> items, DateOnly asOf, ClassifierParams? thresholds = null)
    {
        ClassifierParams p = thresholds ?? new();

        IQueryable<DemandWeek> weeks = WeeklyDemand.Of(lines, replacements, asOf);

        var caps =
            from w in weeks
            group w by new { w.ITEMNUM, w.Warehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Cap = g.Select(w => w.Quantity).Quantile(p.CapQuantile, QuantileMethod.Linear) ?? 0 };

        IQueryable<DemandWeek> capped =
            from w in weeks
            join c in caps on new { w.ITEMNUM, w.Warehouse } equals new { c.ITEMNUM, c.Warehouse }
            select new DemandWeek(w.ITEMNUM, w.Warehouse, w.Week, w.WeeksAgo, w.Quantity > c.Cap ? c.Cap : w.Quantity);

        var weighted =
            from w in capped
            select new { w.ITEMNUM, w.Warehouse, w.WeeksAgo, w.Quantity, Weight = Math.Pow(p.DecayFactor, w.WeeksAgo) };

        var means =
            from w in weighted
            group w by new { w.ITEMNUM, w.Warehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Mean = g.Sum(w => w.Quantity * w.Weight) / g.Sum(w => w.Weight) };

        var weighed =
            from w in weighted
            join m in means on new { w.ITEMNUM, w.Warehouse } equals new { m.ITEMNUM, m.Warehouse }
            select new { w.ITEMNUM, w.Warehouse, w.WeeksAgo, w.Quantity, w.Weight, m.Mean, Square = w.Weight * (w.Quantity - m.Mean) * (w.Quantity - m.Mean) };

        var sums =
            from w in weighed
            group w by new { w.ITEMNUM, w.Warehouse } into g
            select new
            {
                g.Key.ITEMNUM,
                g.Key.Warehouse,
                Weeks = g.Count(),
                WithDemand = g.Count(w => w.Quantity > 0),
                WithoutDemand = g.Count(w => w.Quantity == 0),
                Mean = g.Max(w => w.Mean),
                Deviation = Math.Sqrt(g.Sum(w => w.Square) / g.Sum(w => w.Weight)),
                // 13 weeks, where the activity level looks at 12.
                RecentDemand = g.Sum(w => w.WeeksAgo <= 12 ? w.Quantity : 0),
                RecentWithDemand = g.Count(w => w.WeeksAgo < p.RecentWeeks && w.Quantity > 0),
                TailMax = g.Where(w => w.WeeksAgo < p.BurstTailWeeks).Max(w => w.Quantity),
                TailMean = g.Where(w => w.WeeksAgo < p.BurstMeanWeeks).Average(w => w.Quantity),
            };

        var metrics =
            from s in sums
            join d in DemandPatterns.Of(capped) on new { s.ITEMNUM, s.Warehouse } equals new { d.ITEMNUM, d.Warehouse } into found
            from d in found.DefaultIfEmpty()
            select new
            {
                s.ITEMNUM,
                s.Warehouse,
                s.Weeks,
                s.WithDemand,
                ZeroRatio = (double)s.WithoutDemand / s.Weeks,
                DemandRatio = (double)s.WithDemand / s.Weeks,
                CV = s.Mean > 0 ? s.Deviation / s.Mean : double.PositiveInfinity,
                TrendSlope = d == null ? null : (double?)d.TrendSlope,
                SeasonalStrength = d == null ? null : (double?)d.SeasonalStrength,
                LeastSlope = Math.Max(p.TrendSlope, s.Mean * p.TrendMeanRatio),
                LeastStrength = Math.Max(p.SeasonalStrength, s.Deviation * p.SeasonalDeviationRatio),
                s.RecentDemand,
                s.RecentWithDemand,
                IsBurst = s.TailMax > p.BurstMultiplier * s.TailMean,
            };

        var classified =
            from m in metrics
            select new
            {
                m.ITEMNUM,
                m.Warehouse,
                m.WithDemand,
                m.ZeroRatio,
                m.CV,
                m.TrendSlope,
                m.SeasonalStrength,
                DemandType =
                    m.Weeks <= p.NewItemWeeks ? (m.WithDemand <= p.NewItemWeeks ? "New Item" : "Steady Demand")
                    : m.ZeroRatio > p.SingleZeroRatio && m.RecentDemand <= p.SingleRecentDemand ? "Single Demand"
                    : m.ZeroRatio > p.IntermittentZeroRatio ? "Intermittent Demand"
                    : m.CV < p.SteadyCV && m.DemandRatio > p.SteadyMinWeeksRatio && m.ZeroRatio < p.SteadyMaxZeroRatio ? "Steady Demand"
                    : m.TrendSlope > m.LeastSlope || m.TrendSlope < -m.LeastSlope ? "Trended Demand"
                    : m.SeasonalStrength > m.LeastStrength ? "Seasonal Demand"
                    : m.CV > p.BurstCV && m.ZeroRatio < p.BurstMaxZeroRatio && m.IsBurst ? "Burst Demand"
                    : "Intermittent Demand",
                ActivityLevel =
                    m.ZeroRatio >= p.DormantZeroRatio && m.RecentWithDemand == 0 ? "Dormant"
                    : m.ZeroRatio >= p.InactiveZeroRatio && m.RecentWithDemand <= p.InactiveRecentWeeksWithDemand ? "Inactive"
                    : m.ZeroRatio >= p.OccasionalZeroRatio ? "Occasional"
                    : "Active",
            };

        var ordered = lines.Where(l => l.LODTE <= asOf).Select(l => new { l.ITEMNUM, l.Warehouse }).Distinct();
        var flagged = items.Where(i => i.RPFLAG == "Y").Select(i => new { i.ITEMNUM });

        return
            from o in ordered
            join c in classified on new { o.ITEMNUM, o.Warehouse } equals new { c.ITEMNUM, c.Warehouse } into found
            from c in found.DefaultIfEmpty()
            join r in flagged on o.ITEMNUM equals r.ITEMNUM into flags
            from r in flags.DefaultIfEmpty()
            let isReplaced = c == null || r != null
            orderby o.ITEMNUM, o.Warehouse
            select new DemandClass(
                o.ITEMNUM,
                o.Warehouse,
                isReplaced ? "Replaced" : c.DemandType,
                isReplaced ? 0 : c.WithDemand,
                isReplaced ? 1.0 : c.ZeroRatio,
                isReplaced ? null : c.CV,
                isReplaced ? null : c.TrendSlope,
                isReplaced ? null : c.SeasonalStrength,
                isReplaced ? "Dormant" : c.ActivityLevel,
                asOf);
    }
}
