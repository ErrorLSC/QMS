using Polars.CSharp.Linq;

namespace QMS.Core.Demand;

/// <summary>An order line, from DEMANDHISTORY.</summary>
public sealed record DemandLine(string ITEMNUM, string Warehouse, DateOnly LODTE, double LQORD);

/// <summary>An item (the parent) replaced by another (the child), from DPS.</summary>
public sealed record Replacement(string ITEMNUM_PARENT, string ITEMNUM_CHILD, string TYPE, string USING_EXISTING);

/// <summary>What was ordered of an item in the week that starts on <paramref name="Week"/>, a Monday; the last week is 0 weeks ago.</summary>
public sealed record DemandWeek(string ITEMNUM, string Warehouse, DateOnly Week, int WeeksAgo, double Quantity);

public static class WeeklyDemand
{
    private sealed record Day(DateOnly Date, DateOnly Week);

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
    /// </remarks>
    public static IQueryable<DemandWeek> Of(IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, DateOnly asOf)
    {
        DateOnly last = MondayOf(asOf);
        IQueryable<Day> days = Enumerable.Range(0, asOf.DayNumber - Earliest.DayNumber + 1)
            .Select(i => Earliest.AddDays(i)).Select(d => new Day(d, WarehouseWeekOf(d))).AsPolarsQueryable();
        IQueryable<Monday> mondays = Enumerable.Range(0, (last.DayNumber - Earliest.DayNumber) / 7 + 1)
            .Select(ago => new Monday(last.AddDays(-7 * ago), ago)).AsPolarsQueryable();

        var ordered =
            from line in lines
            join day in days on line.LODTE equals day.Date
            select new { line.ITEMNUM, line.Warehouse, day.Week, line.LQORD };

        var stocked = ordered.Select(o => new { o.ITEMNUM, o.Warehouse }).Distinct();

        var successors =
            from r in replacements
            where r.TYPE == "1" && r.USING_EXISTING == "Y"
            join s in stocked on r.ITEMNUM_CHILD equals s.ITEMNUM
            group r.ITEMNUM_CHILD by new { r.ITEMNUM_PARENT, s.Warehouse } into g
            select new { g.Key.ITEMNUM_PARENT, g.Key.Warehouse, Successor = g.Max() };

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

    private static DateOnly MondayOf(DateOnly date) => date.AddDays(-(((int)date.DayOfWeek + 6) % 7));

    /// <summary>
    /// The warehouse numbered weeks from the year's first Monday (%W) and read the number as an ISO week. In a year that
    /// starts on a Tuesday, Wednesday or Thursday, such as 2025 and 2026, that is the week before. Kept, to give its results.
    /// </summary>
    private static DateOnly WarehouseWeekOf(DateOnly date)
    {
        bool shifted = new DateOnly(date.Year, 1, 1).DayOfWeek is DayOfWeek.Tuesday or DayOfWeek.Wednesday or DayOfWeek.Thursday;
        return MondayOf(date).AddDays(shifted ? -7 : 0);
    }
}
