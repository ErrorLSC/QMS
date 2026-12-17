using System.Globalization;
using Polars.CSharp;
using Polars.CSharp.Linq;

namespace QMS.Core.Demand;

/// <summary>How an item's demand is classified, from ITEM_DEMAND_TYPE, as far as the forecast needs it.</summary>
public sealed record DemandKind(string ITEMNUM, string Warehouse, string DemandType, string ActivityLevel);

/// <summary>A row of ITEM_FORECAST: the demand of the weeks after the as-of date's, as text, and of the first four together.</summary>
public sealed record ItemForecast(
    string ITEMNUM, string Warehouse, double Forecast_monthly, DateOnly ForecastDate, string ForecastModel, string ForecastSeriesJSON);

/// <summary>The settings of the forecast, by default those of forecast_params.yaml.</summary>
public sealed record ForecastParams
{
    /// <summary>A week's weight is this, to the power of the weeks since.</summary>
    public double DecayFactor { get; init; } = 0.9;

    /// <summary>An item's demand is capped at this quantile of its weeks, as for the classification.</summary>
    public double CapQuantile { get; init; } = 0.95;

    /// <summary>The weeks forecast.</summary>
    public int HorizonWeeks { get; init; } = 12;

    /// <summary>Steady demand is the least weekly demand that this share of the weight is not above.</summary>
    public double SteadyQuantile { get; init; } = 0.6;

    /// <summary>Burst demand is this quantile of the weeks, unweighted.</summary>
    public double BurstQuantile { get; init; } = 0.9;

    /// <summary>Seasonal demand is the weighted mean of this many last weeks, shaped by the week of the year.</summary>
    public int SeasonalBaselineWeeks { get; init; } = 12;

    /// <summary>The shape of a week of the year without demand history.</summary>
    public double SeasonalFillProfile { get; init; } = 1.0;

    /// <summary>The smoothing of Croston's method for intermittent demand.</summary>
    public double IntermittentAlpha { get; init; } = 0.1;
}

public static class DemandForecast
{
    public const string Empty = "empty", ColdStart = "cold_start";

    private sealed record Ahead(int Step, int WeekOfYear);

    /// <summary>
    /// The forecast of each classified item and warehouse that has an order up to <paramref name="asOf"/>, for the weeks
    /// after that of <paramref name="asOf"/>, by the method of its demand type.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Demand is weekly as for the classification: moved to replacements, capped, weighted by its age. An item without weeks
    /// left, its demand moved, is "empty"; Single and New items and Dormant and Inactive ones are a "cold_start". Both are
    /// zero, written as Python wrote whole numbers, and so is intermittent demand capped to nothing.
    /// </para>
    /// <list type="bullet">
    /// <item>Steady: the least weekly demand whose weeks up to it hold <see cref="ForecastParams.SteadyQuantile"/> of the
    /// weight. Python drew 1000 weeks by their weight and took their quantile, which comes to this as the draws grow.</item>
    /// <item>Intermittent: Croston's method (SBA) over the weeks with demand. Its smoothing, a running sum in Python, is
    /// summed at once here: a demand's weight is alpha times (1 - alpha) to the power of the demands after it, the first's
    /// without alpha.</item>
    /// <item>Burst: <see cref="ForecastParams.BurstQuantile"/> of the weeks.</item>
    /// <item>Trended: the least-squares line through the weeks, unweighted, carried on, and no lower than zero.</item>
    /// <item>Seasonal: the weighted mean of the last weeks, times the mean of the item's ISO week of the year against the
    /// mean of all its weeks of the year. Week 53 has no shape of its own.</item>
    /// <item>Any other type: the weighted mean.</item>
    /// </list>
    /// <para>The Python version failed on Trended and Seasonal demand, which it never classified, and wrote no row.</para>
    /// </remarks>
    public static IQueryable<ItemForecast> Of(
        IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, IQueryable<DemandKind> kinds, DateOnly asOf, ForecastParams? settings = null)
    {
        ForecastParams p = settings ?? new();
        double alpha = p.IntermittentAlpha;

        DateOnly last = WeeklyDemand.MondayOf(asOf);
        IQueryable<Ahead> ahead = Enumerable.Range(1, p.HorizonWeeks)
            .Select(step => new Ahead(step, ISOWeek.GetWeekOfYear(last.AddDays(7 * step).ToDateTime(TimeOnly.MinValue)))).AsPolarsQueryable();

        IQueryable<DemandWeek> capped = WeeklyDemand.Capped(WeeklyDemand.Of(lines, replacements, asOf), p.CapQuantile);

        var weighted =
            from w in capped
            select new { w.ITEMNUM, w.Warehouse, w.Week, w.WeeksAgo, w.Quantity, Weight = Math.Pow(p.DecayFactor, w.WeeksAgo) };

        // The line is fitted against -WeeksAgo: the last week is at 0, those forecast at 1, 2 and on.
        var stats =
            from w in weighted
            group w by new { w.ITEMNUM, w.Warehouse } into g
            select new
            {
                g.Key.ITEMNUM,
                g.Key.Warehouse,
                Weeks = g.Count(),
                Oldest = g.Max(w => w.WeeksAgo),
                Mean = g.Sum(w => w.Quantity * w.Weight) / g.Sum(w => w.Weight),
                Burst = g.Select(w => w.Quantity).Quantile(p.BurstQuantile, QuantileMethod.Linear) ?? 0,
                Baseline = g.Where(w => w.WeeksAgo < p.SeasonalBaselineWeeks).Sum(w => w.Quantity * w.Weight)
                    / g.Where(w => w.WeeksAgo < p.SeasonalBaselineWeeks).Sum(w => w.Weight),
                X = g.Sum(w => (double)-w.WeeksAgo),
                Y = g.Sum(w => w.Quantity),
                XX = g.Sum(w => (double)w.WeeksAgo * w.WeeksAgo),
                XY = g.Sum(w => -w.WeeksAgo * w.Quantity),
            };

        // One week has no line: its demand is the forecast, the mean as Python takes it.
        var fits =
            from s in stats
            let slope = s.Weeks < 2 ? 0 : (s.Weeks * s.XY - s.X * s.Y) / (s.Weeks * s.XX - s.X * s.X)
            select new { s.ITEMNUM, s.Warehouse, s.Weeks, s.Oldest, s.Mean, s.Burst, s.Baseline, Slope = slope, Intercept = (s.Y - slope * s.X) / s.Weeks };

        var shares =
            from w in weighted
            let key = new { w.ITEMNUM, w.Warehouse }
            select new { w.ITEMNUM, w.Warehouse, w.Quantity, Share = w.Weight.CumSum().Over(key, w.Quantity) / w.Weight.Sum().Over(key) };

        var steady =
            from s in shares
            where s.Share >= p.SteadyQuantile
            group s.Quantity by new { s.ITEMNUM, s.Warehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Level = g.Min() };

        // Each week with demand, with the week of the demand before it (null for the first) and the number of those after it.
        var demanded =
            from w in capped
            where w.Quantity > 0
            let key = new { w.ITEMNUM, w.Warehouse }
            select new
            {
                w.ITEMNUM,
                w.Warehouse,
                w.WeeksAgo,
                w.Quantity,
                Before = ((int?)w.WeeksAgo).Shift(-1).Over(key, w.WeeksAgo),
                After = w.WeeksAgo.Rank(RankMethod.Ordinal).Over(key) - 1,
            };

        // A first demand's interval counts the weeks from the item's first, itself included.
        var croston =
            from d in demanded
            join s in stats on new { d.ITEMNUM, d.Warehouse } equals new { s.ITEMNUM, s.Warehouse }
            let weight = (d.Before == null ? 1 : alpha) * Math.Pow(1 - alpha, d.After)
            group new { Size = weight * d.Quantity, Interval = weight * ((d.Before ?? s.Oldest + 1) - d.WeeksAgo) } by new { d.ITEMNUM, d.Warehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Level = (1 - alpha / 2) * g.Sum(x => x.Size) / g.Sum(x => x.Interval) };

        var byWeekOfYear =
            from w in capped
            group w.Quantity by new { w.ITEMNUM, w.Warehouse, WeekOfYear = (w.Week.AddDays(3).DayOfYear - 1) / 7 + 1 } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, g.Key.WeekOfYear, Mean = g.Average() };

        var profiles =
            from b in byWeekOfYear
            let mean = b.Mean.Average().Over(new { b.ITEMNUM, b.Warehouse })
            where b.WeekOfYear <= 52
            select new { b.ITEMNUM, b.Warehouse, b.WeekOfYear, Shape = mean != 0 ? b.Mean / mean : b.Mean };

        var ordered = lines.Where(l => l.LODTE <= asOf).Select(l => new { l.ITEMNUM, l.Warehouse }).Distinct();

        var methods =
            from k in kinds
            join o in ordered on new { k.ITEMNUM, k.Warehouse } equals new { o.ITEMNUM, o.Warehouse }
            join s in fits on new { k.ITEMNUM, k.Warehouse } equals new { s.ITEMNUM, s.Warehouse } into found
            from s in found.DefaultIfEmpty()
            join c in croston on new { k.ITEMNUM, k.Warehouse } equals new { c.ITEMNUM, c.Warehouse } into intermittent
            from c in intermittent.DefaultIfEmpty()
            join t in steady on new { k.ITEMNUM, k.Warehouse } equals new { t.ITEMNUM, t.Warehouse } into steadies
            from t in steadies.DefaultIfEmpty()
            let model = s == null ? Empty
                : k.DemandType == "Single Demand" || k.DemandType == "New Item" || k.ActivityLevel == "Dormant" || k.ActivityLevel == "Inactive" ? ColdStart
                : k.DemandType
            select new
            {
                k.ITEMNUM,
                k.Warehouse,
                Model = model,
                // Null where Python wrote a whole zero.
                Level = model == Empty || model == ColdStart ? null
                    : model == "Steady Demand" ? (double?)t.Level
                    : model == "Intermittent Demand" ? (c == null ? null : (double?)c.Level)
                    : model == "Burst Demand" ? s.Burst
                    : s.Mean,
                Slope = s == null ? 0 : s.Slope,
                Intercept = s == null ? 0 : s.Intercept,
                Baseline = s == null ? 0 : s.Baseline,
            };

        var values =
            from m in methods
            from a in ahead
            join f in profiles on new { m.ITEMNUM, m.Warehouse, a.WeekOfYear } equals new { f.ITEMNUM, f.Warehouse, f.WeekOfYear } into shaped
            from f in shaped.DefaultIfEmpty()
            let value = m.Model == "Trended Demand" ? Math.Max(0, m.Intercept + m.Slope * a.Step)
                : m.Model == "Seasonal Demand" ? (f == null ? p.SeasonalFillProfile : f.Shape) * m.Baseline
                : m.Level
            // Rounded as numpy rounds: halves of a cent to even.
            let rounded = value == null ? null : (double?)(Math.Round(value.Value * 100) / 100)
            // As Python writes a float: 40.0, 30.17.
            let digits = (rounded ?? 0).ToString("R", CultureInfo.InvariantCulture)
            select new { m.ITEMNUM, m.Warehouse, m.Model, a.Step, Value = value ?? 0, Text = rounded == null ? "0" : digits.Contains('.') ? digits : digits + ".0" };

        return
            from v in values
            group v by new { v.ITEMNUM, v.Warehouse, v.Model } into g
            orderby g.Key.ITEMNUM, g.Key.Warehouse
            select new ItemForecast(
                g.Key.ITEMNUM,
                g.Key.Warehouse,
                Math.Round(g.Where(v => v.Step <= 4).Sum(v => v.Value) * 100) / 100,
                asOf,
                g.Key.Model,
                "[" + string.Join(", ", g.OrderBy(v => v.Step).Select(v => v.Text)) + "]");
    }
}
