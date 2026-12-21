using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;

namespace QMS.Web;

/// <summary>
/// An item's stock against the most it needs (<see cref="StockLevel"/>), with its description, activity level and
/// standard cost: the over stock's value by QMS's weekly cycle and by the one measured, and the weeks the over stock
/// would last at the plan's weekly demand (null: none).
/// </summary>
public sealed record StockItem(
    string ITEMNUM, string? ITEMDESC, string Warehouse, string? ActivityLevel, double OnHand, double OnOrder, double SafetyStock, double WeeklyForecast,
    double MinLot, double MaxStock, double OverStock, double OverValue, double StockValue, double? CoverWeeks, long OrdersPastYear, double? MeasuredCycleWeeks,
    double? MeasuredMaxStock, double? MeasuredOverStock, double? MeasuredOverValue);

/// <summary>What the items shown come to.</summary>
public sealed record StockHealthTotal(long Items, long Over, long MeasuredOver, double StockValue, double OverValue, double MeasuredOverValue);

/// <summary>A day's stock health, as a frame the page's queries run on.</summary>
public sealed record StockBook(DateOnly Day, DataFrame Frame) : IDisposable
{
    private sealed record Name(string ITEMNUM, string? IDESC);

    private sealed record Cost(string ITEMNUM, double? ISCST);

    public IQueryable<StockItem> Items => Frame.AsQueryable<StockItem>();

    public static IQueryable<StockItem> Of(DataFrame levels, DataFrame masters, DataFrame costs, DataFrame kinds) =>
        from l in levels.AsQueryable<StockLevel>()
        join n in masters.AsQueryable<Name>() on l.ITEMNUM equals n.ITEMNUM into named
        from n in named.DefaultIfEmpty()
        join c in costs.AsQueryable<Cost>() on l.ITEMNUM equals c.ITEMNUM into costed
        from c in costed.DefaultIfEmpty()
        join k in kinds.AsQueryable<DemandClass>() on new { l.ITEMNUM, l.Warehouse } equals new { k.ITEMNUM, k.Warehouse } into classed
        from k in classed.DefaultIfEmpty()
        let cost = c == null ? 0 : c.ISCST ?? 0
        orderby l.ITEMNUM, l.Warehouse
        select new StockItem(
            l.ITEMNUM, n == null ? null : n.IDESC, l.Warehouse, k == null ? null : k.ActivityLevel, l.OnHand, l.OnOrder, l.SafetyStock, l.WeeklyForecast, l.MinLot,
            l.MaxStock, l.OverStock, l.OverStock * cost, (l.OnHand + l.OnOrder) * cost, l.WeeklyForecast > 0 ? l.OverStock / l.WeeklyForecast : null,
            l.OrdersPastYear, l.MeasuredCycleWeeks, l.MeasuredMaxStock, l.MeasuredOverStock, l.MeasuredOverStock == null ? null : l.MeasuredOverStock * cost);

    /// <summary>The items in a warehouse (null: all) with a text in their number or description; with <paramref name="over"/> those only over stock by QMS's cycle.</summary>
    public static IQueryable<StockItem> Filter(IQueryable<StockItem> items, bool over, string? warehouse, string? text)
    {
        if (over) items = items.Where(i => i.OverStock > 1e-9);
        if (!string.IsNullOrEmpty(warehouse)) items = items.Where(i => i.Warehouse == warehouse);
        if (text?.Trim().ToUpperInvariant() is { Length: > 0 } wanted)
            items = items.Where(i => i.ITEMNUM.ToUpper().Contains(wanted) || (i.ITEMDESC ?? "").ToUpper().Contains(wanted));
        return items.OrderByDescending(i => i.OverValue).ThenByDescending(i => i.OverStock).ThenBy(i => i.ITEMNUM).ThenBy(i => i.Warehouse);
    }

    public static StockHealthTotal Total(IQueryable<StockItem> items) =>
        (from i in items
         group i by 1 into g
         select new StockHealthTotal(
             g.Count(), g.Sum(i => i.OverStock > 1e-9 ? 1L : 0L), g.Sum(i => (i.MeasuredOverStock ?? 0) > 1e-9 ? 1L : 0L), g.Sum(i => i.StockValue), g.Sum(i => i.OverValue),
             g.Sum(i => i.MeasuredOverValue ?? 0))).ToList().FirstOrDefault() ?? new(0, 0, 0, 0, 0, 0);

    public void Dispose() => Frame.Dispose();
}
