using Polars.CSharp.Linq;

namespace QMS.Core.Demand;

/// <summary>
/// The least-squares line through an item's weeks, unweighted, against -WeeksAgo: the last week is at 0, the weeks after
/// it at 1, 2 and on. <paramref name="Deviation"/> is the sample deviation of the weeks from it, null for fewer than two.
/// </summary>
internal sealed record TrendFit(string ITEMNUM, string Warehouse, double Slope, double Intercept, double? Deviation);

internal static class TrendLine
{
    /// <summary>The line of each item; one week has none, it is level at that week's demand.</summary>
    public static IQueryable<TrendFit> Of(IQueryable<DemandWeek> weeks)
    {
        var sums =
            from w in weeks
            group w by new { w.ITEMNUM, w.Warehouse } into g
            select new
            {
                g.Key.ITEMNUM,
                g.Key.Warehouse,
                Weeks = g.Count(),
                X = g.Sum(w => (double)-w.WeeksAgo),
                Y = g.Sum(w => w.Quantity),
                XX = g.Sum(w => (double)w.WeeksAgo * w.WeeksAgo),
                XY = g.Sum(w => -w.WeeksAgo * w.Quantity),
            };

        var lines =
            from s in sums
            let slope = s.Weeks < 2 ? 0 : (s.Weeks * s.XY - s.X * s.Y) / (s.Weeks * s.XX - s.X * s.X)
            select new { s.ITEMNUM, s.Warehouse, Slope = slope, Intercept = (s.Y - slope * s.X) / s.Weeks };

        return
            from w in weeks
            join l in lines on new { w.ITEMNUM, w.Warehouse } equals new { l.ITEMNUM, l.Warehouse }
            let residual = w.Quantity - (l.Intercept - l.Slope * w.WeeksAgo)
            let key = new { w.ITEMNUM, w.Warehouse }
            group new { l.Slope, l.Intercept, Deviation = residual.Std().Over(key) } by key into g
            select new TrendFit(g.Key.ITEMNUM, g.Key.Warehouse, g.Max(x => x.Slope), g.Max(x => x.Intercept), g.Max(x => x.Deviation));
    }
}
