using Polars.CSharp.Linq;

namespace QMS.Core.Demand;

/// <summary>The safety stock of a demand type and lead-time band (<see cref="SafetyCalibration.Bands"/>) times <paramref name="Factor"/>.</summary>
public sealed record GroupFactor(string DemandType, string LeadBand, double Factor);

/// <summary>
/// What the backtest says of a group's safety stock: whether the formula, unscaled, covers its demand as often as the
/// group aims at, and by what factor it would. <paramref name="Factor"/> is fitted on all the cuts, <paramref name="EarlyFactor"/>
/// on the earlier half and <paramref name="LateFactor"/> on the later; <paramref name="LateCovered"/> is how often the later
/// half is covered at the earlier half's factor. The factor is offered where <paramref name="Withheld"/> is null, else
/// that says why not.
/// </summary>
/// <param name="Items">The items (an item at a warehouse) measured with a safety stock, at any cut.</param>
/// <param name="Covered">How often the demand was covered at factor 1, over all the cuts.</param>
public sealed record CalibrationGroup(
    string DemandType, string LeadBand, long Items, long EarlyItems, long LateItems, double Aim, double Covered,
    double? EarlyFactor, double? LateFactor, double? Factor, double? LateCovered, string? Withheld);

/// <summary>
/// The calibration of the safety stock by group: a factor per demand type and lead-time band that the backtest found the
/// formula needs to reach the service level aimed at. The backtest offers it; a manager adopts it, or not.
/// </summary>
/// <remarks>
/// A group is offered a factor only where the evidence holds: enough items in all and in each half of the cuts, and the two
/// halves fitted apart agree. An item is counted once however many cuts measure it, as its cuts overlap. Factors lie from
/// <see cref="Least"/> to <see cref="Most"/>: one below the least is the least (still covering as often), one above the most
/// is none, as so much more stock is a question of the formula and not of a factor. The fit is against the formula as it
/// is (factor 1, no group factors), so a second backtest after an adoption offers the same and not their product.
/// </remarks>
public static class SafetyCalibration
{
    public const int LeastItems = 30, LeastHalfItems = 15;

    /// <summary>The most the halves' factors may differ by.</summary>
    public const double Agreement = 0.25;

    public const double Least = 0.5, Most = 2;

    /// <summary>The lead-time bands, in whole weeks begun.</summary>
    public static readonly string[] Bands = ["1-4", "5-8", "9+"];

    /// <summary>The band of a lead time in weeks (as <see cref="SafetyStock.Of"/> and <see cref="Backtest.Run"/> count them).</summary>
    public static string Band(long weeks) => weeks <= 4 ? "1-4" : weeks <= 8 ? "5-8" : "9+";

    private sealed record Measured(string DemandType, string LeadBand, string ITEMNUM, string Warehouse, bool Late);

    /// <summary>The groups of <paramref name="rows"/> (by the formula unscaled) with a safety stock, the earlier half of the cuts before <paramref name="split"/>.</summary>
    public static List<CalibrationGroup> Of(IQueryable<BacktestRow> rows, DateOnly split)
    {
        IQueryable<BacktestRow> stocked = rows.Where(r => r.ServiceLevel != null);
        List<Measured> items = [.. (
            from r in stocked
            select new Measured(r.DemandType, r.LeadWeeks <= 4 ? "1-4" : r.LeadWeeks <= 8 ? "5-8" : "9+", r.ITEMNUM, r.Warehouse, r.Cut >= split)).Distinct().ToList()];

        List<CalibrationGroup> groups = [];
        foreach (var g in items.GroupBy(i => (i.DemandType, i.LeadBand)).OrderBy(g => g.Key.DemandType, StringComparer.Ordinal).ThenBy(g => Array.IndexOf(Bands, g.Key.LeadBand)))
        {
            (string type, string band) = g.Key;
            long all = g.Select(i => (i.ITEMNUM, i.Warehouse)).Distinct().LongCount(), early = g.LongCount(i => !i.Late), late = g.LongCount(i => i.Late);
            IQueryable<BacktestRow> mine = stocked.Where(r => r.DemandType == type && (band == "1-4" ? r.LeadWeeks <= 4 : band == "5-8" ? r.LeadWeeks > 4 && r.LeadWeeks <= 8 : r.LeadWeeks > 8));
            IQueryable<BacktestRow> before = mine.Where(r => r.Cut < split), after = mine.Where(r => r.Cut >= split);
            Backtest.Coverage cover = Backtest.CoverOf(mine);
            double? Fit(IQueryable<BacktestRow> part) => Backtest.ScaleFor(part, most: Most) is double k ? Math.Max(k, Least) : null;
            double? fitted = all >= LeastItems ? Fit(mine) : null, first = early > 0 ? Fit(before) : null, second = late > 0 ? Fit(after) : null;
            double? lateCovered = first is double f && late > 0 ? Backtest.CoverOf(Backtest.Scaled(after, f)).Covered : null;
            string? withheld =
                all < LeastItems ? $"Fewer than {LeastItems} items."
                : early < LeastHalfItems || late < LeastHalfItems ? $"Fewer than {LeastHalfItems} items in the earlier or the later cutoff dates."
                : fitted == null || first == null || second == null ? $"The target is not reached with {Most:0.#} times the safety stock."
                : Math.Abs(first.Value - second.Value) > Agreement + 1e-9 ? $"The earlier and later cutoff dates disagree ({first:0.00} against {second:0.00})."
                : Math.Abs(fitted.Value - 1) < 1e-9 ? "No change: the formula meets the target."
                : null;
            groups.Add(new(type, band, all, early, late, cover.Aim, cover.Covered, first, second, fitted, lateCovered, withheld));
        }
        return groups;
    }

    /// <summary>The factors offered: those of the groups not withheld.</summary>
    public static List<GroupFactor> Offered(IEnumerable<CalibrationGroup> groups) =>
        [.. groups.Where(g => g.Withheld == null && g.Factor != null).Select(g => new GroupFactor(g.DemandType, g.LeadBand, g.Factor!.Value))];
}
