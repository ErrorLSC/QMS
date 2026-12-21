using Polars.CSharp;
using Polars.CSharp.Linq;

namespace QMS.Core.Demand;

/// <summary>
/// The target service level of an item set by two classes in place of the formula's score: how much its demand varies
/// (X, Y, Z by the CV of its weekly demand) and how much it is worth (A, B, C by its annual usage value, a Pareto
/// classification within its warehouse). <paramref name="A"/>, <paramref name="B"/> and <paramref name="C"/> are the
/// levels of X, Y and Z in that value class.
/// </summary>
/// <remarks>
/// The limits of X and Y are quantiles of the CV of the items the formula keeps a safety stock for, taken anew in each
/// run, not fixed CVs: spare parts vary far more than the goods the usual limits (0.5 and 1) were made for, and at
/// those limits nearly all would be Z (production, 2025-07: every stocked item above 1, the median 1.9).
/// </remarks>
/// <param name="XQuantile">Demand whose CV is at most this quantile is X.</param>
/// <param name="YQuantile">Demand whose CV is at most this quantile, and above <paramref name="XQuantile"/>'s, is Y; above it, without a CV, or with an infinite one, Z.</param>
/// <param name="AShare">The items, most valuable first, that make up this share of a warehouse's annual usage value are A, the one that crosses it among them.</param>
/// <param name="BShare">The next up to this share are B; the rest, and those without value, C.</param>
public sealed record ServiceMatrix(double XQuantile, double YQuantile, double AShare, double BShare, IReadOnlyList<double> A, IReadOnlyList<double> B, IReadOnlyList<double> C)
{
    /// <summary>The weeks of demand an annual usage value counts, the week of the as-of date among them.</summary>
    public const int ValueWeeks = 52;

    public static readonly string[] Values = ["A", "B", "C"], Variabilities = ["X", "Y", "Z"];

    /// <summary>The level of a cell, as "AX".</summary>
    public double Level(string cell) => (cell[0] switch { 'A' => A, 'B' => B, _ => C })[cell[1] - 'X'];

    /// <summary>The nine cells with their levels.</summary>
    public IEnumerable<(string Cell, double Level)> Cells() =>
        from v in Values from x in Variabilities select (v + x, Level(v + x));

    /// <summary>Refuses a matrix that cannot be used, in the words of the settings.</summary>
    public ServiceMatrix Checked()
    {
        if (!(XQuantile > 0 && XQuantile < YQuantile && YQuantile < 1))
            throw new InvalidDataException($"safety.service_levels needs 0 < x_quantile < y_quantile < 1, not {XQuantile} and {YQuantile}.");
        if (!(AShare > 0 && AShare < BShare && BShare < 1)) throw new InvalidDataException($"safety.service_levels needs 0 < a_share < b_share < 1, not {AShare} and {BShare}.");
        foreach ((string name, IReadOnlyList<double> row) in new[] { ("a", A), ("b", B), ("c", C) })
        {
            if (row.Count != 3) throw new InvalidDataException($"safety.service_levels.{name} lists the levels of X, Y and Z: three, not {row.Count}.");
            if (row.Any(l => !(l >= 0.5 && l <= 0.999)))
                throw new InvalidDataException($"safety.service_levels.{name}: a service level is from 0.5 to 0.999, not {string.Join(", ", row)}.");
        }
        return this;
    }
}

/// <summary>
/// An item's annual usage value at its warehouse and its classes (<see cref="ServiceMatrix"/>): "A" to "C", "X" to "Z", the cell "AX".
/// <paramref name="XLimit"/> and <paramref name="YLimit"/> are the CVs the quantiles came to.</summary>
public sealed record ServiceClass(
    string ITEMNUM, string Warehouse, double AnnualValue, double ShareBefore, double? CV, double XLimit, double YLimit, string ValueClass, string Variability, string Cell);

public static class ServiceClasses
{
    private sealed record Valued(string ITEMNUM, string Warehouse, double AnnualValue, double Less, double? CV);

    private sealed record Limits(int One, double X, double Y);

    /// <summary>
    /// The classes of each classified item and warehouse as of <paramref name="asOf"/>. The annual usage value is the
    /// standard cost times the demand of the last <see cref="ServiceMatrix.ValueWeeks"/> weeks, uncapped; an item without
    /// a cost is worth nothing. Items are ranked within their warehouse by value, then item number, so that ties fall
    /// the same way in every run; <c>ShareBefore</c> is the share of the warehouse's value of the items ranked above.
    /// The CV is the classification's (ITEM_DEMAND_TYPE, the weighted deviation of the capped weeks over their mean); its
    /// limits are the quantiles of the finite CVs of the items whose type and activity the formula stocks, all warehouses
    /// together (a branch alone has too few). Without any such item, every item is Z.
    /// </summary>
    public static IQueryable<ServiceClass> Of(
        IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, IQueryable<DemandClass> classes, IQueryable<ItemCost> costs, DateOnly asOf, ServiceMatrix matrix)
    {
        double xq = matrix.XQuantile, yq = matrix.YQuantile, ashare = matrix.AShare, bshare = matrix.BShare;
        string[] formulas = [.. SafetyStock.Formulas];
        IQueryable<Limits> limits =
            from c in classes
            where formulas.Contains(c.DemandType) && c.ActivityLevel != "Dormant" && c.ActivityLevel != "Inactive" && c.CV != null && c.CV < double.PositiveInfinity
            group c.CV!.Value by 1 into g
            select new Limits(g.Key, g.Quantile(xq, QuantileMethod.Linear) ?? 0, g.Quantile(yq, QuantileMethod.Linear) ?? 0);
        var demand =
            from w in WeeklyDemand.Of(lines, replacements, asOf)
            where w.WeeksAgo < ServiceMatrix.ValueWeeks
            group w.Quantity by new { w.ITEMNUM, w.Warehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Quantity = g.Sum() };

        IQueryable<Valued> valued =
            from c in classes
            join d in demand on new { c.ITEMNUM, c.Warehouse } equals new { d.ITEMNUM, d.Warehouse } into asked
            from d in asked.DefaultIfEmpty()
            join i in costs on c.ITEMNUM equals i.ITEMNUM into costed
            from i in costed.DefaultIfEmpty()
            let value = Math.Max(0, (d == null ? 0 : d.Quantity) * (i == null ? 0 : i.ISCST ?? 0))
            select new Valued(c.ITEMNUM, c.Warehouse, value, -value, c.CV);

        return
            from v in valued
            join q in limits on 1 equals q.One into limited
            from q in limited.DefaultIfEmpty()
            let xcv = q == null ? double.NegativeInfinity : q.X
            let ycv = q == null ? double.NegativeInfinity : q.Y
            let total = v.AnnualValue.Sum().Over(v.Warehouse)
            let before = v.AnnualValue.CumSum().Over(v.Warehouse, new { v.Less, v.ITEMNUM }) - v.AnnualValue
            let share = total > 0 ? before / total : 1
            let abc = v.AnnualValue <= 0 ? "C" : share < ashare ? "A" : share < bshare ? "B" : "C"
            let xyz = v.CV == null || !double.IsFinite(v.CV ?? double.NaN) ? "Z" : v.CV <= xcv ? "X" : v.CV <= ycv ? "Y" : "Z"
            orderby v.ITEMNUM, v.Warehouse
            select new ServiceClass(v.ITEMNUM, v.Warehouse, v.AnnualValue, share, v.CV, xcv, ycv, abc, xyz, abc + xyz);
    }
}
