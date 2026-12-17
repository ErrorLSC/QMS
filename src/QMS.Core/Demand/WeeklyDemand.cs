using Polars.CSharp;
using Polars.CSharp.Linq;

namespace QMS.Core.Demand;

/// <summary>An order line, from DEMANDHISTORY (see <see cref="DemandHistory.Lines"/>).</summary>
public sealed record DemandLine(string ITEMNUM, string Warehouse, DateOnly LODTE, double LQORD);

/// <summary>The order lines that are demand.</summary>
public static class DemandHistory
{
    /// <summary>
    /// The lines of DEMANDHISTORY as <see cref="DemandLine"/>s, without the kits received from assembly: a service job of
    /// work type ASX consumes its components (positive lines) and puts the finished kit into stock (a negative line). That
    /// receipt is not a return: counted, it took from the kit's sales. Other negative lines are returns (REP: bought by
    /// mistake and brought back) and do offset the demand. Python counted the receipts.
    /// </summary>
    public const string Lines = "SELECT ITEMNUM, Warehouse, LODTE, LQORD FROM DEMANDHISTORY WHERE SBSWKT IS DISTINCT FROM 'ASX' OR LQORD >= 0";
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
            where line.LODTE <= asOf
            select new { line.ITEMNUM, line.Warehouse, Week = line.LODTE.AddDays(-(((int)line.LODTE.DayOfWeek + 6) % 7)), line.LQORD };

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
        var stocked = lines.Where(l => l.LODTE <= asOf).Select(l => new { l.ITEMNUM, l.Warehouse }).Distinct();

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
