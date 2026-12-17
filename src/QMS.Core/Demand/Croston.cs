using Polars.CSharp;
using Polars.CSharp.Linq;

namespace QMS.Core.Demand;

/// <summary>
/// Croston's smoothing of an item's demands: <paramref name="Size"/> of their quantities, <paramref name="Interval"/> of
/// the weeks between them. <paramref name="SizeDeviation"/> is the sample deviation of the quantities, null for one.
/// </summary>
internal sealed record CrostonFit(string ITEMNUM, string Warehouse, double Size, double Interval, long Demands, double? SizeDeviation);

/// <summary>The smoothed share of an item's weeks with demand, by TSB (see <see cref="Croston.Probabilities"/>).</summary>
internal sealed record DemandProbability(string ITEMNUM, string Warehouse, double Probability);

internal static class Croston
{
    /// <summary>The fit of each item with a week of demand; the weeks of an item start with its first order.</summary>
    /// <remarks>
    /// Python smoothed step by step from the first demand. Summed at once, a demand's weight is alpha times (1 - alpha)
    /// to the power of the demands after it, the first's without alpha. A first demand's interval counts the weeks from
    /// the item's first, itself included.
    /// </remarks>
    public static IQueryable<CrostonFit> Of(IQueryable<DemandWeek> weeks, double alpha)
    {
        var oldest =
            from w in weeks
            group w.WeeksAgo by new { w.ITEMNUM, w.Warehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, WeeksAgo = g.Max() };

        // Each week with demand, with the week of the demand before it (null for the first) and the number of those after it.
        var demanded =
            from w in weeks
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
                Deviation = w.Quantity.Std().Over(key),
            };

        return
            from d in demanded
            join o in oldest on new { d.ITEMNUM, d.Warehouse } equals new { o.ITEMNUM, o.Warehouse }
            let weight = (d.Before == null ? 1 : alpha) * Math.Pow(1 - alpha, d.After)
            group new { Size = weight * d.Quantity, Interval = weight * ((d.Before ?? o.WeeksAgo + 1) - d.WeeksAgo), d.Deviation } by new { d.ITEMNUM, d.Warehouse } into g
            select new CrostonFit(g.Key.ITEMNUM, g.Key.Warehouse, g.Sum(x => x.Size), g.Sum(x => x.Interval), g.Count(), g.Max(x => x.Deviation));
    }

    /// <summary>
    /// The probability of demand in a week by Teunter, Syntetos and Babai (TSB): smoothed every week, with demand or not,
    /// so that it falls through weeks without demand, where Croston's interval waits for the next demand. Starting at 1
    /// in the item's first week (that of its first order), each later week moves it <paramref name="beta"/> of the way to
    /// 1 or 0.
    /// </summary>
    public static IQueryable<DemandProbability> Probabilities(IQueryable<DemandWeek> weeks, double beta) =>
        from w in weeks
        let key = new { w.ITEMNUM, w.Warehouse }
        let first = w.WeeksAgo == w.WeeksAgo.Max().Over(key)
        group (first ? 1 : w.Quantity > 0 ? beta : 0) * Math.Pow(1 - beta, w.WeeksAgo) by key into g
        select new DemandProbability(g.Key.ITEMNUM, g.Key.Warehouse, g.Sum());
}
