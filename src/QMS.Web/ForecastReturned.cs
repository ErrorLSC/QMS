using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;

namespace QMS.Web;

/// <summary>An item's week as <see cref="RtfWeek"/> has it, with the item's description.</summary>
public sealed record PromiseWeek(
    string ITEMNUM, string? ITEMDESC, string Warehouse, DateOnly WeekStart, double Orders, double NetForecast, double Demand, double Bought, double ToOrder,
    double Late, DateOnly? LateUntil, double Short, double Rtf, double Gap, double GapValue);

/// <summary>What can be promised of an item over the weeks asked for.</summary>
/// <param name="FirstGap">The first week not wholly promised.</param>
/// <param name="Until">When the last of what comes late is there.</param>
public sealed record PromiseItem(
    string ITEMNUM, string? ITEMDESC, string Warehouse, double Demand, double Rtf, double Late, double Short, double Gap, double GapValue, DateOnly? FirstGap, DateOnly? Until);

/// <summary>What all the items asked for miss in a week.</summary>
public sealed record GapWeek(DateOnly WeekStart, double Demand, double Rtf, double Late, double Short);

/// <summary>What all the items asked for come to; <paramref name="Bought"/> of what is promised is on hand or on a PO.</summary>
public sealed record PromiseTotal(double Demand, double Rtf, double Bought, double Gap, double GapValue);

/// <summary>A day's return to forecast, as a frame the page's queries run on.</summary>
public sealed record PromiseBook(DateOnly Day, DataFrame Frame) : IDisposable
{
    private sealed record Name(string ITEMNUM, string? IDESC);

    public IQueryable<PromiseWeek> Weeks => Frame.AsQueryable<PromiseWeek>();

    public static IQueryable<PromiseWeek> Of(DataFrame rtf, DataFrame masters) =>
        from w in rtf.AsQueryable<RtfWeek>()
        join n in masters.AsQueryable<Name>() on w.ITEMNUM equals n.ITEMNUM into named
        from n in named.DefaultIfEmpty()
        orderby w.ITEMNUM, w.Warehouse, w.WeekStart
        select new PromiseWeek(
            w.ITEMNUM, n == null ? null : n.IDESC, w.Warehouse, w.WeekStart, w.Orders, w.NetForecast, w.Demand, w.OnHand + w.PoLine, w.Planned + w.Future, w.Late,
            w.LateUntil, w.Short, w.Rtf, w.Gap, w.GapValue);

    /// <summary>The weeks of the items in a warehouse (null: all) with a text in their number or description.</summary>
    public static IQueryable<PromiseWeek> Filter(IQueryable<PromiseWeek> weeks, string? warehouse, string? text)
    {
        if (!string.IsNullOrEmpty(warehouse)) weeks = weeks.Where(w => w.Warehouse == warehouse);
        if (text?.Trim().ToUpperInvariant() is { Length: > 0 } wanted)
            weeks = weeks.Where(w => w.ITEMNUM.ToUpper().Contains(wanted) || (w.ITEMDESC ?? "").ToUpper().Contains(wanted));
        return weeks;
    }

    /// <summary>Each item over the weeks, what it misses dearest first; with <paramref name="missing"/> those only that miss some.</summary>
    public static IQueryable<PromiseItem> Items(IQueryable<PromiseWeek> weeks, bool missing)
    {
        IQueryable<PromiseItem> items =
            from w in weeks
            group w by new { w.ITEMNUM, w.ITEMDESC, w.Warehouse } into g
            select new PromiseItem(
                g.Key.ITEMNUM, g.Key.ITEMDESC, g.Key.Warehouse, g.Sum(w => w.Demand), g.Sum(w => w.Rtf), g.Sum(w => w.Late), g.Sum(w => w.Short), g.Sum(w => w.Gap),
                g.Sum(w => w.GapValue), g.Min(w => w.Gap > 0 ? w.WeekStart : (DateOnly?)null), g.Max(w => w.LateUntil));
        if (missing) items = items.Where(i => i.Gap > 0);
        return items.OrderByDescending(i => i.GapValue).ThenByDescending(i => i.Gap).ThenBy(i => i.ITEMNUM).ThenBy(i => i.Warehouse);
    }

    public static IQueryable<GapWeek> Gaps(IQueryable<PromiseWeek> weeks) =>
        from w in weeks
        group w by w.WeekStart into g
        orderby g.Key
        select new GapWeek(g.Key, g.Sum(w => w.Demand), g.Sum(w => w.Rtf), g.Sum(w => w.Late), g.Sum(w => w.Short));

    public static PromiseTotal Total(IQueryable<PromiseWeek> weeks) =>
        (from w in weeks
         group w by 1 into g
         select new PromiseTotal(g.Sum(w => w.Demand), g.Sum(w => w.Rtf), g.Sum(w => w.Bought), g.Sum(w => w.Gap), g.Sum(w => w.GapValue))).ToList().FirstOrDefault() ?? new(0, 0, 0, 0, 0);

    public void Dispose() => Frame.Dispose();
}
