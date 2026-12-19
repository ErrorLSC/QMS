using Polars.CSharp;
using Polars.CSharp.Linq;

namespace QMS.Core.Demand;

/// <summary>
/// An order line as demand: its latest version in DEMANDHISTORY_RAW (see <see cref="QMS.Core.Storage.Sources.Lines"/>),
/// counted on <paramref name="Date"/>, the day it was ordered or the day it was wanted by the run's <see cref="DemandDate"/>.
/// </summary>
public sealed record DemandLine(string ITEMNUM, string Warehouse, DateOnly Date, double LQORD);

/// <summary>
/// A customer's order line (<paramref name="LORD"/>, <paramref name="LLINE"/>) with both its dates: <paramref name="Ordered"/>
/// (LODTE) and <paramref name="Requested"/>, the day the customer wants it (LRDTE, never before it was ordered).
/// </summary>
public sealed record OrderLine(string ITEMNUM, string Warehouse, DateOnly Ordered, DateOnly Requested, double LQORD, string LORD = "", string LLINE = "");

/// <summary>
/// The day an order line's demand counts on, in the history the classification, the forecast and the safety stock are
/// made of ([forecast] demand_date).
/// </summary>
public enum DemandDate
{
    /// <summary>The day it was ordered (LODTE): placed early, demand comes early.</summary>
    Ordered,

    /// <summary>
    /// The day the customer wants it (LRDTE, not before it was ordered): when the stock must be there. The default: the
    /// history ends where the known orders begin, which forecast consumption counts (<see cref="ForecastConsumption"/>).
    /// </summary>
    Requested,
}

/// <summary>An item (the parent) replaced by another (the child), from DPS.</summary>
public sealed record Replacement(string ITEMNUM_PARENT, string ITEMNUM_CHILD, string TYPE, string USING_EXISTING);

/// <summary>What was ordered of an item in the week that starts on <paramref name="Week"/>, a Monday; the last week is 0 weeks ago.</summary>
public sealed record DemandWeek(string ITEMNUM, string Warehouse, DateOnly Week, int WeeksAgo, double Quantity);

/// <summary>The item <paramref name="Successor"/> that takes over <paramref name="ITEMNUM_PARENT"/> in a warehouse.</summary>
internal sealed record Succession(string ITEMNUM_PARENT, string Warehouse, string Successor);

public static class WeeklyDemand
{
    private sealed record Monday(DateOnly Week, int WeeksAgo);

    private static readonly DateOnly Earliest = new(1990, 1, 1); // a Monday, long before any order

    /// <summary>
    /// The demand of each item and warehouse from its first week to the week of <paramref name="asOf"/>, weeks without
    /// an order included as 0. The demand of a replaced item counts for the item that replaces it.
    /// </summary>
    /// <remarks>
    /// Demand moves to a replacement only where that has demand of its own in the same warehouse, and one step only: if
    /// A is replaced by B and B by C, A's demand goes to B. An item has one replacement: an outdated one is deleted in the
    /// ERP when a newer takes its place. Should several be left all the same, the highest item number takes it all.
    /// <para>
    /// The Python version numbered weeks from the year's first Monday (%W) and read the number as an ISO week, which put
    /// the orders of a year that starts on a Tuesday, Wednesday or Thursday, such as 2025, one week early.
    /// </para>
    /// </remarks>
    public static IQueryable<DemandWeek> Of(IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, DateOnly asOf)
    {
        DateOnly last = MondayOf(asOf);
        IQueryable<Monday> mondays = Enumerable.Range(0, (last.DayNumber - Earliest.DayNumber) / 7 + 1)
            .Select(ago => new Monday(last.AddDays(-7 * ago), ago)).AsPolarsQueryable();

        var ordered =
            from line in lines
            where line.Date <= asOf
            select new { line.ITEMNUM, line.Warehouse, Week = line.Date.AddDays(-(((int)line.Date.DayOfWeek + 6) % 7)), line.LQORD };

        IQueryable<Succession> successors = Successors(lines, replacements, asOf);

        var weekly =
            from o in ordered
            join s in successors on new { o.ITEMNUM, o.Warehouse } equals new { ITEMNUM = s.ITEMNUM_PARENT, s.Warehouse } into found
            from s in found.DefaultIfEmpty()
            group o.LQORD by new { ITEMNUM = s == null ? o.ITEMNUM : s.Successor, o.Warehouse, o.Week } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, g.Key.Week, Quantity = g.Sum() };

        var firsts =
            from w in weekly
            group w.Week by new { w.ITEMNUM, w.Warehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, First = g.Min() };

        return
            from f in firsts
            from m in mondays
            where m.Week >= f.First
            join w in weekly on new { f.ITEMNUM, f.Warehouse, m.Week } equals new { w.ITEMNUM, w.Warehouse, w.Week } into found
            from w in found.DefaultIfEmpty()
            orderby f.ITEMNUM, f.Warehouse, m.Week
            select new DemandWeek(f.ITEMNUM, f.Warehouse, m.Week, m.WeeksAgo, w == null ? 0 : w.Quantity);
    }

    /// <summary>
    /// The item that takes over a replaced item's demand, and its stock, in each warehouse: of the replacements that use the
    /// existing stock and have orders there up to <paramref name="asOf"/>, the highest item number. See <see cref="Of"/>.
    /// </summary>
    internal static IQueryable<Succession> Successors(IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, DateOnly asOf)
    {
        var stocked = lines.Where(l => l.Date <= asOf).Select(l => new { l.ITEMNUM, l.Warehouse }).Distinct();

        return
            from r in replacements
            where r.TYPE == "1" && r.USING_EXISTING == "Y"
            join s in stocked on r.ITEMNUM_CHILD equals s.ITEMNUM
            group r.ITEMNUM_CHILD by new { r.ITEMNUM_PARENT, s.Warehouse } into g
            select new Succession(g.Key.ITEMNUM_PARENT, g.Key.Warehouse, g.Max()!);
    }

    /// <summary>Each week's demand, capped at the <paramref name="quantile"/> of its item's weeks (linear between two).</summary>
    /// <remarks>Before anything is counted: an item ordered in fewer weeks than the quantile leaves out has no demand left.</remarks>
    public static IQueryable<DemandWeek> Capped(IQueryable<DemandWeek> weeks, double quantile)
    {
        var caps =
            from w in weeks
            group w by new { w.ITEMNUM, w.Warehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Cap = g.Select(w => w.Quantity).Quantile(quantile, QuantileMethod.Linear) ?? 0 };

        return
            from w in weeks
            join c in caps on new { w.ITEMNUM, w.Warehouse } equals new { c.ITEMNUM, c.Warehouse }
            select new DemandWeek(w.ITEMNUM, w.Warehouse, w.Week, w.WeeksAgo, w.Quantity > c.Cap ? c.Cap : w.Quantity);
    }

    internal static DateOnly MondayOf(DateOnly date) => date.AddDays(-(((int)date.DayOfWeek + 6) % 7));
}
