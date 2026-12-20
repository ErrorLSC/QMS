using System.Text.Json;
using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.Storage;

namespace QMS.Core.Scenarios;

/// <summary>
/// A month of a planner's forecast that is over, on the days it counted: the pieces it foresaw, those the history foresaw
/// on the day it was published, and those that came.
/// </summary>
/// <param name="Id">The production forecast's.</param>
/// <param name="From">The first day counted, <paramref name="To"/> the last: the whole month, unless it began, was ended or was replaced within it.</param>
/// <param name="Statistic">Null where there is none to compare with: the plan of that day did not reach so far, or is not kept.</param>
/// <param name="New">Whether the item had no demand of its own to go by in that plan (<see cref="ForecastBases.NeedsSafety"/>): its history said nothing.</param>
public sealed record ScoredMonth(long Id, DateOnly From, DateOnly To, double Foreseen, double? Statistic, double Came, bool New = false);

/// <summary>Whether a planner's forecast was nearer to what came than the history's.</summary>
public enum ForecastVerdict
{
    /// <summary>No month of it can be compared.</summary>
    None,

    /// <summary>A new product's: its history said nothing, and nothing is easily beaten.</summary>
    New,

    Better,
    Same,
    Worse,
}

/// <summary>Months of planners' forecasts together: how far they were off, each month by itself, and how far the history would have been.</summary>
public sealed record ForecastScore(IReadOnlyList<ScoredMonth> Months)
{
    public bool New { get; } = Months.Any(m => m.New);

    /// <summary>Less than this many pieces, or than this share of what came, is no difference.</summary>
    public const double LeastPieces = 1, LeastShare = 0.05;

    /// <summary>The months that have the history's forecast beside them; a new product's none.</summary>
    public IReadOnlyList<ScoredMonth> Compared { get; } = Months.Any(m => m.New) ? [] : [.. Months.Where(m => m.Statistic != null)];

    public double Foreseen => Months.Sum(m => m.Foreseen);
    public double Came => Months.Sum(m => m.Came);

    /// <summary>The pieces it missed by, over or under, all its months.</summary>
    public double Off => Months.Sum(m => Math.Abs(m.Foreseen - m.Came));

    /// <summary>The pieces nearer (above 0) or farther (below) than the history, in the months compared.</summary>
    public double Gain => Compared.Sum(m => Math.Abs(m.Statistic!.Value - m.Came) - Math.Abs(m.Foreseen - m.Came));

    public ForecastVerdict Verdict => New ? ForecastVerdict.New : Compared.Count == 0 ? ForecastVerdict.None
        : Math.Abs(Gain) < Math.Max(LeastPieces, LeastShare * Math.Abs(Compared.Sum(m => m.Came))) ? ForecastVerdict.Same
        : Gain > 0 ? ForecastVerdict.Better : ForecastVerdict.Worse;
}

/// <summary>
/// The planners' forecasts measured once their months are over: against the demand that came, beside what the item's history
/// foresaw. Both are taken as they stood on the day the planner's was published, so neither knows more than the other; and
/// the demand is counted as the forecast counts it, by the day wanted, with that of the items it replaced.
/// </summary>
/// <remarks>Nothing is kept for it: the planners' file has the forecasts, the lake the plan of every day, the history the orders.</remarks>
public static class ForecastScores
{
    private sealed record Kept(string ITEMNUM, string Warehouse, string ForecastSeriesJSON);

    private sealed record Beside(string ITEMNUM, string Warehouse, string? StatisticSeriesJSON);

    /// <summary>The demand of the items as the forecast counts it, each on its day, up to <paramref name="day"/>: their own and that of the items they replaced.</summary>
    /// <remarks>An item replaced since keeps its own orders here: they are what was foreseen.</remarks>
    public static ILookup<(string ITEMNUM, string Warehouse), DemandLine> Demand(Sources source, IReadOnlyCollection<string> items, DateOnly day)
    {
        string[] wanted = [.. items.Distinct()];
        if (wanted.Length == 0) return Array.Empty<DemandLine>().ToLookup(l => (l.ITEMNUM, l.Warehouse));
        ILookup<(string, string), string> heirs = WeeklyDemand.Successors(source.Lines(), source.Replacements(), day).Where(s => wanted.Contains(s.Successor)).ToList()
            .ToLookup(s => (s.ITEMNUM_PARENT, s.Warehouse), s => s.Successor);
        string[] all = [.. wanted.Concat(heirs.Select(h => h.Key.Item1)).Distinct()];
        return Until(source.Lines(), all, day).ToList()
            .SelectMany(l => heirs[(l.ITEMNUM, l.Warehouse)].Select(heir => l with { ITEMNUM = heir }).Concat(wanted.Contains(l.ITEMNUM) ? [l] : []))
            .ToLookup(l => (l.ITEMNUM, l.Warehouse));
    }

    /// <summary>The order lines of the items up to <paramref name="day"/>.</summary>
    public static IQueryable<DemandLine> Until(IQueryable<DemandLine> lines, string[] items, DateOnly day) => lines.Where(l => items.Contains(l.ITEMNUM) && l.Date <= day);

    /// <summary>The first day a forecast is measured on: the first its plan foresaw, the Monday after its week, or its own first if later.</summary>
    private static DateOnly Begins(ProductionForecast f)
    {
        DateOnly ahead = WeeklyDemand.MondayOf(f.From).AddDays(7);
        return f.Forecast.From > ahead ? f.Forecast.From : ahead;
    }

    /// <summary>
    /// The days each forecast counted on: from its first to its last, unless ended before; of a day several cover, the
    /// newest has it, as the plans took it.
    /// </summary>
    /// <param name="all">Every forecast there is of the items, whichever are asked for.</param>
    internal static List<(ProductionForecast Forecast, DateOnly Day)> Days(IEnumerable<ProductionForecast> all)
    {
        List<(ProductionForecast, DateOnly)> days = [];
        foreach (var item in all.GroupBy(f => (f.Forecast.ITEMNUM, f.Forecast.Warehouse)))
        {
            HashSet<DateOnly> taken = [];
            foreach (ProductionForecast f in item.OrderByDescending(f => f.Id))
            {
                DateOnly last = f.EndedOn is DateOnly ended && ended <= f.Forecast.To ? ended.AddDays(-1) : f.Forecast.To;
                for (DateOnly day = Begins(f); day <= last; day = day.AddDays(1))
                    if (taken.Add(day)) days.Add((f, day));
            }
        }
        return days;
    }

    /// <summary>The months over by <paramref name="day"/> of every forecast, by its id; none for one with no month over yet.</summary>
    /// <param name="source">The published plan of <paramref name="day"/>: its orders are those known then.</param>
    public static ILookup<long, ScoredMonth> Of(PlanLake lake, Sources source, IReadOnlyList<ProductionForecast> all, DateOnly day)
    {
        var months = Days(all).GroupBy(d => (d.Forecast.Id, d.Day.Year, d.Day.Month)).Where(g => g.Max(d => d.Day) <= day).ToList();
        if (months.Count == 0) return Array.Empty<ScoredMonth>().ToLookup(m => m.Id);
        ProductionForecast[] measured = [.. months.Select(g => g.First().Forecast).DistinctBy(f => f.Id)];
        ILookup<(string, string), DemandLine> came = Demand(source, [.. measured.Select(f => f.Forecast.ITEMNUM)], day);
        Dictionary<(DateOnly, string, string), double[]> statistics = measured.GroupBy(f => f.From).SelectMany(g =>
            Statistics(lake, g.Key, [.. g.Select(f => f.Forecast.ITEMNUM).Distinct()]).Select(s => (Key: (g.Key, s.Key.ITEMNUM, s.Key.Warehouse), s.Value))).ToDictionary(s => s.Key, s => s.Value);

        HashSet<(DateOnly, string, string)> known = [.. measured.GroupBy(f => f.From).SelectMany(g => Known(lake, g.Key, [.. g.Select(f => f.Forecast)]).Select(k => (g.Key, k.ITEMNUM, k.Warehouse)))];

        return months.Select(g =>
        {
            ProductionForecast f = g.First().Forecast;
            HashSet<DateOnly> on = [.. g.Select(d => d.Day)];
            double[]? weeks = statistics.GetValueOrDefault((f.From, f.Forecast.ITEMNUM, f.Forecast.Warehouse));
            DateOnly ahead = WeeklyDemand.MondayOf(f.From).AddDays(7);
            return new ScoredMonth(
                f.Id, on.Min(), on.Max(), f.Forecast.Quantity * on.Count / DateTime.DaysInMonth(g.Key.Year, g.Key.Month),
                // A month the plan saw only the beginning of is not compared: what it said of the rest is not known.
                weeks == null || on.Max() >= ahead.AddDays(7 * weeks.Length) ? null : on.Sum(d => weeks[(d.DayNumber - ahead.DayNumber) / 7] / 7),
                came[(f.Forecast.ITEMNUM, f.Forecast.Warehouse)].Where(l => on.Contains(l.Date)).Sum(l => l.LQORD),
                f.Forecast.Safety != null || !known.Contains((f.From, f.Forecast.ITEMNUM, f.Forecast.Warehouse)));
        }).OrderBy(m => m.From).ToLookup(m => m.Id);
    }

    /// <summary>Those of the items that had demand of their own to go by in the plan published for <paramref name="day"/>; all where it kept no classes.</summary>
    private static List<(string ITEMNUM, string Warehouse)> Known(PlanLake lake, DateOnly day, ForecastAdjustment[] forecasts)
    {
        if (!lake.Has(DemandTypeTable.Name) || lake.Published(DemandTypeTable.Name, day) is not DataFrame rows) return [.. forecasts.Select(f => (f.ITEMNUM, f.Warehouse)).Distinct()];
        using (rows)
        {
            string[] items = [.. forecasts.Select(f => f.ITEMNUM).Distinct()];
            return [.. rows.AsQueryable<DemandClass>().Where(c => items.Contains(c.ITEMNUM)).ToList().Where(c => !ForecastBases.NeedsSafety(c)).Select(c => (c.ITEMNUM, c.Warehouse))];
        }
    }

    /// <summary>What the history of the items foresaw in the plan published for <paramref name="day"/>, week by week; nothing where that plan is not kept.</summary>
    private static Dictionary<(string ITEMNUM, string Warehouse), double[]> Statistics(PlanLake lake, DateOnly day, string[] items)
    {
        if (!lake.Has(ForecastTable.Name) || lake.Published(ForecastTable.Name, day) is not DataFrame rows) return [];
        using (rows)
        {
            // Beside the planners', where they had one; else the forecast is the statistic.
            Dictionary<(string, string), string?> beside = rows.Columns.Contains(nameof(ItemForecast.StatisticSeriesJSON))
                ? rows.AsQueryable<Beside>().Where(f => items.Contains(f.ITEMNUM)).ToList().ToDictionary(f => (f.ITEMNUM, f.Warehouse), f => f.StatisticSeriesJSON) : [];
            return rows.AsQueryable<Kept>().Where(f => items.Contains(f.ITEMNUM)).ToList()
                .ToDictionary(f => (f.ITEMNUM, f.Warehouse), f => JsonSerializer.Deserialize<double[]>(beside.GetValueOrDefault((f.ITEMNUM, f.Warehouse)) ?? f.ForecastSeriesJSON)!);
        }
    }
}
