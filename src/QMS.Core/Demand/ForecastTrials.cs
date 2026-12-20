using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Storage;

namespace QMS.Core.Demand;

/// <summary>
/// How a statistical method would do for an item: the four weeks it foresees now, and how far it was off at the cuts tried,
/// the pieces it missed by, over or under, against those that came, and the <paramref name="Bias"/>, over them; null where
/// nothing came to measure against.
/// </summary>
/// <param name="Method">One of <see cref="DemandForecast.Methods"/>.</param>
/// <param name="InUse">Whether the plan forecasts the item by it.</param>
public sealed record MethodTrial(string Method, double FourWeeks, double? Error, double? Bias, bool InUse);

/// <summary>The methods tried on one item's past, the best first, and last those that foresee nothing now, however well they did: at <paramref name="Cuts"/> cuts four weeks apart, each foreseeing the next four.</summary>
/// <param name="Came">What came in those weeks together.</param>
public sealed record MethodTrials(IReadOnlyList<MethodTrial> Methods, int Cuts, double Came);

/// <summary>Any statistical method on one item, whatever its demand is classified as: for a planner who knows better which fits.</summary>
/// <remarks>The item's demand is its own and that of the items it replaced, as the plan counts it. The methods are the engine's (<see cref="DemandForecast.Weeks"/>).</remarks>
public static class ForecastTrials
{
    /// <summary>The cuts tried at the most, and the weeks each foresees.</summary>
    public const int MostCuts = 6, Ahead = 4;

    /// <summary>The weeks of history a cut needs: with fewer, the item was new, and no method had anything to go by.</summary>
    public const int LeastWeeks = 9;

    /// <summary>The item's weeks, from its first on; none where it was never ordered there.</summary>
    private static List<DemandWeek> History(Sources source, string item, string warehouse, DateOnly day) =>
        [.. WeeklyDemand.Of(source.Lines(), source.Replacements(), day).Where(w => w.ITEMNUM == item && w.Warehouse == warehouse).ToList().OrderBy(w => w.Week)];

    /// <summary>Each method's forecast of the weeks after <paramref name="cut"/>, from the history up to it: the item once by each, named after the method.</summary>
    private static ILookup<string, double> Foresee(IReadOnlyList<DemandWeek> history, IReadOnlyList<string> methods, DateOnly cut, ForecastParams settings)
    {
        IQueryable<DemandLine> lines = methods.SelectMany(m => history.Where(w => w.Week <= cut).Select(w => new DemandLine(m, "", w.Week, w.Quantity))).AsPolarsQueryable();
        IQueryable<DemandKind> kinds = methods.Select(m => new DemandKind(m, "", m, "Active")).AsPolarsQueryable();
        // A method asked for is that method: those the settings put in the types' place do not apply.
        return DemandForecast.Weeks(lines, Array.Empty<Replacement>().AsPolarsQueryable(), kinds, cut, settings with { MethodsByType = new Dictionary<string, string>() })
            .ToList().OrderBy(w => w.Step).ToLookup(w => w.ITEMNUM, w => w.Quantity ?? 0);
    }

    /// <summary>The item's forecast by a method, week by week.</summary>
    /// <exception cref="ArgumentException">There is no such method, the item was never ordered there, or the method finds no demand in its orders.</exception>
    internal static IReadOnlyList<double> By(Sources source, DateOnly day, string item, string warehouse, string? method, ForecastParams settings)
    {
        if (method == null || !DemandForecast.Methods.Contains(method)) throw new ArgumentException($"Select a statistical model: {string.Join(", ", DemandForecast.Methods)}.");
        List<DemandWeek> history = History(source, item, warehouse, day);
        if (history.Count == 0) throw new ArgumentException($"Item {item} has no order history at warehouse {warehouse}. No statistical model can be applied.");
        double[] weeks = [.. Foresee(history, [method], day, settings)[method]];
        return weeks.Sum() > 0 ? weeks : throw new ArgumentException($"This model projects no demand for item {item} at warehouse {warehouse} due to insufficient orders. Select another model or enter quantities manually.");
    }

    /// <summary>Every method on the item: what it foresees now, and how it did at the last cuts. None where it was never ordered there.</summary>
    public static MethodTrials Of(Sources source, DateOnly day, string item, string warehouse, ForecastParams settings)
    {
        List<DemandWeek> history = History(source, item, warehouse, day);
        if (history.Count == 0) return new([], 0, 0);
        IReadOnlyList<string> methods = DemandForecast.Methods;
        ILookup<string, double> now = Foresee(history, methods, day, settings);

        // Whole weeks only: this one is not over.
        DateOnly last = WeeklyDemand.MondayOf(day).AddDays(-1);
        Dictionary<string, (double Off, double Over)> missed = methods.ToDictionary(m => m, _ => (0.0, 0.0));
        double came = 0;
        int cuts = 0;
        for (DateOnly cut = last.AddDays(-7 * Ahead); cuts < MostCuts && history.Count(w => w.Week <= cut) >= LeastWeeks; cut = cut.AddDays(-7 * Ahead), cuts++)
        {
            double actual = history.Where(w => w.Week > cut && w.Week <= cut.AddDays(7 * Ahead)).Sum(w => w.Quantity);
            came += actual;
            ILookup<string, double> then = Foresee(history, methods, cut, settings);
            foreach (string m in methods)
            {
                double over = then[m].Take(Ahead).Sum() - actual;
                missed[m] = (missed[m].Off + Math.Abs(over), missed[m].Over + over);
            }
        }

        DemandClass? known = ForecastBases.ClassOf(source, item, warehouse);
        string? used = known == null || known.DemandType is "Single Demand" or "New Item" or "Replaced" or NewProducts.Type || known.ActivityLevel is "Dormant" or "Inactive" ? null
            : settings.MethodsByType.GetValueOrDefault(known.DemandType, known.DemandType);
        return new(
            [.. methods.Select(m => new MethodTrial(m, now[m].Take(Ahead).Sum(), came > 0 ? missed[m].Off / came : null, came > 0 ? missed[m].Over / came : null, m == used))
                .OrderBy(t => t.FourWeeks <= 0).ThenBy(t => t.Error ?? 0).ThenByDescending(t => t.InUse)],
            cuts, came);
    }
}
