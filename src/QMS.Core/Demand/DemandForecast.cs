using System.Globalization;
using Polars.CSharp;
using Polars.CSharp.Linq;

using QMS.Core.Route;

namespace QMS.Core.Demand;

/// <summary>How an item's demand is classified, from ITEM_DEMAND_TYPE, as far as the forecast needs it.</summary>
public sealed record DemandKind(string ITEMNUM, string Warehouse, string DemandType, string ActivityLevel);

/// <summary>
/// A row of ITEM_FORECAST: the demand of the weeks after the as-of date's, as text, and of the first four together. Where the
/// planners adjusted it (<see cref="ForecastAdjustments"/>), the statistical forecast beside it, and why; null where not.
/// </summary>
public sealed record ItemForecast(
    string ITEMNUM, string Warehouse, double Forecast_monthly, DateOnly ForecastDate, string ForecastModel, string ForecastSeriesJSON,
    double? Statistic_monthly = null, string? StatisticSeriesJSON = null, string? AdjustedWhy = null);

/// <summary>
/// The forecast of an item for the week <paramref name="Step"/> weeks after the as-of date's; <paramref name="Quantity"/> is
/// null where there is no forecast (empty or cold start, or intermittent demand capped to nothing), which counts as 0.
/// </summary>
public sealed record ForecastWeek(string ITEMNUM, string Warehouse, string ForecastModel, int Step, double? Quantity);

/// <summary>The settings of the forecast, by default those of forecast_params.yaml.</summary>
public sealed record ForecastParams
{
    /// <summary>A week's weight is this, to the power of the weeks since.</summary>
    public double DecayFactor { get; init; } = 0.9;

    /// <summary>An item's demand is capped at this quantile of its weeks, as for the classification.</summary>
    public double CapQuantile { get; init; } = 0.95;

    /// <summary>
    /// The planning horizon's weeks by default: half a year, the longest lead time SmartMRP orders by (some 26 weeks), so
    /// that what is ordered today is seen to arrive within the plan.
    /// </summary>
    public const int DefaultHorizonWeeks = 26;

    /// <summary>
    /// The planning horizon: the weeks forecast, and so the weeks MRP projects the stock over and the inventory plan
    /// (<see cref="Planning.InventoryPlan"/>) runs to. Lead-time demand beyond it repeats the last week's forecast (MRP, consolidation).
    /// </summary>
    public int HorizonWeeks { get; init; } = DefaultHorizonWeeks;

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

    /// <summary>
    /// Methods in place of the demand types' own, by type: steady and trended demand by the weighted mean, which the
    /// backtest found to cover them as often with less forecast and stock (`qms backtest ... --compare safety`,
    /// `--compare trended`). Empty for each type's own, as Python.
    /// </summary>
    public IReadOnlyDictionary<string, string> MethodsByType { get; init; } = new Dictionary<string, string>
    {
        ["Steady Demand"] = DemandForecast.WeightedMean,
        // Trended items are mostly lumps that happened to lean: the line forecast them worst of all (WAPE 99 %, bias -69 %).
        ["Trended Demand"] = DemandForecast.WeightedMean,
    };

    /// <summary>The smoothing of the probability of demand in TSB's method, each week.</summary>
    public double TsbBeta { get; init; } = 0.1;

    /// <summary>The weeks before its own whose forecast a known order consumes (<see cref="ForecastConsumption"/>): three months.</summary>
    public int ConsumeBackwardWeeks { get; init; } = 13;

    /// <summary>The weeks after its own whose forecast a known order consumes: none, so that excess orders leave later forecasts alone.</summary>
    public int ConsumeForwardWeeks { get; init; }

    /// <summary>The most of a week's forecast one order consumes (above 0; 1 the whole), the rest over-consumed; null for no limit.</summary>
    public double? ConsumeOutlierShare { get; init; }
}

public static class DemandForecast
{
    public const string Empty = "empty", ColdStart = "cold_start";

    /// <summary>A method no demand type has yet: TSB, Croston's size times the probability of demand (see <see cref="Croston.Probabilities"/>).</summary>
    public const string Tsb = "TSB";

    /// <summary>The weighted mean of the weeks, the method of no demand type.</summary>
    public const string WeightedMean = "Weighted Mean";

    /// <summary>The demand types that have a forecast method of their own: the keys <see cref="ForecastParams.MethodsByType"/> may have.</summary>
    public static readonly IReadOnlyList<string> Types = ["Steady Demand", "Seasonal Demand", "Trended Demand", "Intermittent Demand", "Burst Demand"];

    /// <summary>The methods <see cref="ForecastParams.MethodsByType"/> may name: a type's own, the weighted mean, TSB.</summary>
    public static readonly IReadOnlyList<string> Methods = [.. Types, WeightedMean, Tsb];

    private sealed record TypeMethod(string DemandType, string Method);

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
    /// <item>Steady, by default, the weighted mean instead (<see cref="ForecastParams.MethodsByType"/>); by its own method:
    /// the least weekly demand whose weeks up to it hold <see cref="ForecastParams.SteadyQuantile"/> of the
    /// weight. Python drew 1000 weeks by their weight and took their quantile, which comes to this as the draws grow.</item>
    /// <item>Intermittent: Croston's method (SBA) over the weeks with demand, see <see cref="Croston"/>.</item>
    /// <item>Burst: <see cref="ForecastParams.BurstQuantile"/> of the weeks.</item>
    /// <item>Trended: the least-squares line through the weeks, unweighted, carried on, and no lower than zero.</item>
    /// <item>Seasonal: the weighted mean of the last weeks, times the mean of the item's ISO week of the year against the
    /// mean of all its weeks of the year. Week 53 has no shape of its own.</item>
    /// <item>Any other type: the weighted mean.</item>
    /// </list>
    /// <para>The Python version failed on Trended and Seasonal demand, which it never classified, and wrote no row.</para>
    /// </remarks>
    public static IQueryable<ItemForecast> Of(
        IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, IQueryable<DemandKind> kinds, DateOnly asOf, ForecastParams? settings = null) =>
        Rows(Weeks(lines, replacements, kinds, asOf, settings), asOf);

    /// <summary>The rows of ITEM_FORECAST for a forecast week by week.</summary>
    public static IQueryable<ItemForecast> Rows(IQueryable<ForecastWeek> weeks, DateOnly asOf)
    {
        var values =
            from w in weeks
            // Rounded as numpy rounds: halves of a cent to even.
            let rounded = w.Quantity == null ? null : (double?)(Math.Round(w.Quantity.Value * 100) / 100)
            // As Python writes a float: 40.0, 30.17.
            let digits = (rounded ?? 0).ToString("R", CultureInfo.InvariantCulture)
            select new { w.ITEMNUM, w.Warehouse, w.ForecastModel, w.Step, Value = w.Quantity ?? 0, Text = rounded == null ? "0" : digits.Contains('.') ? digits : digits + ".0" };

        return
            from v in values
            group v by new { v.ITEMNUM, v.Warehouse, v.ForecastModel } into g
            orderby g.Key.ITEMNUM, g.Key.Warehouse
            select new ItemForecast(
                g.Key.ITEMNUM,
                g.Key.Warehouse,
                Math.Round(g.Where(v => v.Step <= 4).Sum(v => v.Value) * 100) / 100,
                asOf,
                g.Key.ForecastModel,
                "[" + string.Join(", ", g.OrderBy(v => v.Step).Select(v => v.Text)) + "]",
                null, null, null);
    }

    /// <summary>The forecast of <see cref="Of"/>, week by week and unrounded.</summary>
    public static IQueryable<ForecastWeek> Weeks(
        IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, IQueryable<DemandKind> kinds, DateOnly asOf, ForecastParams? settings = null)
    {
        ForecastParams p = settings ?? new();
        double alpha = p.IntermittentAlpha;
        IQueryable<TypeMethod> instead = p.MethodsByType.Select(m => new TypeMethod(m.Key, m.Value)).AsPolarsQueryable();
        kinds =
            from k in kinds
            join m in instead on k.DemandType equals m.DemandType into mapped
            from m in mapped.DefaultIfEmpty()
            select new DemandKind(k.ITEMNUM, k.Warehouse, m == null ? k.DemandType : m.Method, k.ActivityLevel);

        DateOnly last = WeeklyDemand.MondayOf(asOf);
        IQueryable<Ahead> ahead = Enumerable.Range(1, p.HorizonWeeks)
            .Select(step => new Ahead(step, ISOWeek.GetWeekOfYear(last.AddDays(7 * step).ToDateTime(TimeOnly.MinValue)))).AsPolarsQueryable();

        IQueryable<DemandWeek> capped = WeeklyDemand.Capped(WeeklyDemand.Of(lines, replacements, asOf), p.CapQuantile);

        var weighted =
            from w in capped
            select new { w.ITEMNUM, w.Warehouse, w.Week, w.WeeksAgo, w.Quantity, Weight = Math.Pow(p.DecayFactor, w.WeeksAgo) };

        var stats =
            from w in weighted
            group w by new { w.ITEMNUM, w.Warehouse } into g
            select new
            {
                g.Key.ITEMNUM,
                g.Key.Warehouse,
                Weeks = g.Count(),
                Mean = g.Sum(w => w.Quantity * w.Weight) / g.Sum(w => w.Weight),
                Burst = g.Select(w => w.Quantity).Quantile(p.BurstQuantile, QuantileMethod.Linear) ?? 0,
                Baseline = g.Where(w => w.WeeksAgo < p.SeasonalBaselineWeeks).Sum(w => w.Quantity * w.Weight)
                    / g.Where(w => w.WeeksAgo < p.SeasonalBaselineWeeks).Sum(w => w.Weight),
            };

        var fits =
            from s in stats
            join t in TrendLine.Of(capped) on new { s.ITEMNUM, s.Warehouse } equals new { t.ITEMNUM, t.Warehouse }
            select new { s.ITEMNUM, s.Warehouse, s.Weeks, s.Mean, s.Burst, s.Baseline, t.Slope, t.Intercept };

        var shares =
            from w in weighted
            let key = new { w.ITEMNUM, w.Warehouse }
            select new { w.ITEMNUM, w.Warehouse, w.Quantity, Share = w.Weight.CumSum().Over(key, w.Quantity) / w.Weight.Sum().Over(key) };

        var steady =
            from s in shares
            where s.Share >= p.SteadyQuantile
            group s.Quantity by new { s.ITEMNUM, s.Warehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Level = g.Min() };

        var croston =
            from c in Croston.Of(capped, alpha)
            join q in Croston.Probabilities(capped, p.TsbBeta) on new { c.ITEMNUM, c.Warehouse } equals new { q.ITEMNUM, q.Warehouse }
            select new { c.ITEMNUM, c.Warehouse, Level = (1 - alpha / 2) * c.Size / c.Interval, Tsb = q.Probability * c.Size };

        var byWeekOfYear =
            from w in capped
            group w.Quantity by new { w.ITEMNUM, w.Warehouse, WeekOfYear = (w.Week.AddDays(3).DayOfYear - 1) / 7 + 1 } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, g.Key.WeekOfYear, Mean = g.Average() };

        var profiles =
            from b in byWeekOfYear
            let mean = b.Mean.Average().Over(new { b.ITEMNUM, b.Warehouse })
            where b.WeekOfYear <= 52
            select new { b.ITEMNUM, b.Warehouse, b.WeekOfYear, Shape = mean != 0 ? b.Mean / mean : b.Mean };

        var ordered = lines.Where(l => l.Date <= asOf).Select(l => new { l.ITEMNUM, l.Warehouse }).Distinct();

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
                    : model == Tsb ? (c == null ? null : (double?)c.Tsb)
                    : model == "Burst Demand" ? s.Burst
                    : s.Mean,
                Slope = s == null ? 0 : s.Slope,
                Intercept = s == null ? 0 : s.Intercept,
                Baseline = s == null ? 0 : s.Baseline,
            };

        return
            from m in methods
            from a in ahead
            join f in profiles on new { m.ITEMNUM, m.Warehouse, a.WeekOfYear } equals new { f.ITEMNUM, f.Warehouse, f.WeekOfYear } into shaped
            from f in shaped.DefaultIfEmpty()
            orderby m.ITEMNUM, m.Warehouse, a.Step
            select new ForecastWeek(
                m.ITEMNUM,
                m.Warehouse,
                m.Model,
                a.Step,
                m.Model == "Trended Demand" ? Math.Max(0, m.Intercept + m.Slope * a.Step)
                    : m.Model == "Seasonal Demand" ? (f == null ? p.SeasonalFillProfile : f.Shape) * m.Baseline
                    : m.Level);
    }

    /// <summary>
    /// Each item's forecast, step 1 (the week after the cut) first, a missing quantity 0: grouped by item and warehouse in
    /// the engine (Polars.NET's ToLookup keeps the rows' order within a group). An item without a forecast has none.
    /// </summary>
    public static ILookup<ItemPlace, double> ByItem(IQueryable<ForecastWeek> forecast) =>
        forecast.OrderBy(f => f.Step).ToLookup(f => new ItemPlace(f.ITEMNUM, f.Warehouse), f => f.Quantity ?? 0);
}
