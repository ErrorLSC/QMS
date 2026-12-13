using Polars.CSharp.Linq;

namespace QMS.Core.Demand;

/// <summary>
/// How an item's demand moves. <paramref name="TrendSlope"/> is the mean change of its trend from week to week,
/// <paramref name="SeasonalStrength"/> the mean distance of a week from that trend by its place in a cycle of four weeks.
/// </summary>
public sealed record DemandPattern(string ITEMNUM, string Warehouse, double TrendSlope, double SeasonalStrength);

/// <summary>A classical additive decomposition over four weeks, as <c>seasonal_decompose</c> of Python's statsmodels does it.</summary>
public static class DemandPatterns
{
    private const int Cycle = 4;

    /// <summary>The pattern of each item and warehouse with at least two cycles of weeks; those with fewer are left out.</summary>
    /// <param name="weeks">Every week of an item from its first to the last, without gaps.</param>
    public static IQueryable<DemandPattern> Of(IQueryable<DemandWeek> weeks)
    {
        // The mean of the four weeks around each; as four have no middle one, the outer two of five count half.
        // It is null for the first two weeks and the last two.
        var smoothed =
            from w in weeks
            let quantity = (double?)w.Quantity
            select new
            {
                w.ITEMNUM,
                w.Warehouse,
                w.WeeksAgo,
                Place = w.WeeksAgo % Cycle,
                w.Quantity,
                Trend = (quantity.Shift(2).Over(new { w.ITEMNUM, w.Warehouse }, w.WeeksAgo) / 2 + quantity.Shift(1).Over(new { w.ITEMNUM, w.Warehouse }, w.WeeksAgo) + quantity
                    + quantity.Shift(-1).Over(new { w.ITEMNUM, w.Warehouse }, w.WeeksAgo) + quantity.Shift(-2).Over(new { w.ITEMNUM, w.Warehouse }, w.WeeksAgo) / 2) / Cycle,
            };

        var changes =
            from s in smoothed
            select new { s.ITEMNUM, s.Warehouse, Change = s.Trend - s.Trend.Shift(-1).Over(new { s.ITEMNUM, s.Warehouse }, s.WeeksAgo) };

        var slopes =
            from c in changes
            group c by new { c.ITEMNUM, c.Warehouse } into g
            where g.Count() >= 2 * Cycle
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Slope = g.Average(c => c.Change) ?? 0 };

        var places =
            from s in smoothed
            group s by new { s.ITEMNUM, s.Warehouse, s.Place } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Weeks = g.Count(), Offset = g.Average(s => s.Quantity - s.Trend) };

        var seasons =
            from p in places
            select new { p.ITEMNUM, p.Warehouse, p.Weeks, Season = p.Offset - p.Offset.Average().Over(new { p.ITEMNUM, p.Warehouse }) };

        var strengths =
            from s in seasons
            group s by new { s.ITEMNUM, s.Warehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Strength = (g.Sum(s => Math.Abs(s.Season ?? 0) * s.Weeks)) / g.Sum(s => s.Weeks) };

        return
            from s in slopes
            join t in strengths on new { s.ITEMNUM, s.Warehouse } equals new { t.ITEMNUM, t.Warehouse }
            orderby s.ITEMNUM, s.Warehouse
            select new DemandPattern(s.ITEMNUM, s.Warehouse, s.Slope, t.Strength);
    }
}
