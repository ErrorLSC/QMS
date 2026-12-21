using Polars.CSharp;
using Polars.CSharp.Linq;
using QMS.Core.Demand;

namespace QMS.Web;

/// <summary>
/// A supply without demand in a plan (an excess peg), with its item's description, activity level and standard cost, and
/// <paramref name="CoverWeeks"/>: the weeks it would last at the item's forecast over the horizon (null: no forecast).
/// </summary>
public sealed record ExcessRow(
    string ITEMNUM, string? ITEMDESC, string Warehouse, string Reason, string SupplyKind, string SupplyRef, DateOnly? AvailableDate, double Quantity,
    double Value, string? ActivityLevel, double? CoverWeeks);

/// <summary>What one reason of excess comes to.</summary>
public sealed record ExcessTotal(string Reason, long Rows, double Quantity, double Value);

/// <summary>A day's excess, as a frame the page's queries run on.</summary>
public sealed record ExcessBook(DateOnly Day, DataFrame Frame) : IDisposable
{
    private sealed record Name(string ITEMNUM, string? IDESC);

    private sealed record Cost(string ITEMNUM, double? ISCST);

    private sealed record Rate(string ITEMNUM, string Warehouse, double Weekly);

    public IQueryable<ExcessRow> Rows => Frame.AsQueryable<ExcessRow>();

    /// <summary>The words of a reason (<see cref="Pegging.ExcessReasons"/>); a plan older than the reasons has none.</summary>
    public static string Label(string reason) => reason switch
    {
        Pegging.NoDemand => "No demand", Pegging.LotSize => "Lot size (MOQ or rounding)", Pegging.NewItem => "New item PO line",
        Pegging.PoBeyondDemand => "PO line beyond horizon demand", Pegging.StockBeyondDemand => "Stock beyond horizon demand", _ => "Not classified",
    };

    /// <summary>The excess pegs of <paramref name="pegs"/>, with the forecast over <paramref name="horizonWeeks"/> as the rate of cover.</summary>
    public static IQueryable<ExcessRow> Of(DataFrame pegs, DataFrame masters, DataFrame costs, DataFrame kinds, int horizonWeeks)
    {
        IQueryable<Rate> rates =
            from p in pegs.AsQueryable<Peg>()
            where p.DemandKind == Pegging.Forecast
            group p.Quantity by new { p.ITEMNUM, p.Warehouse } into g
            select new Rate(g.Key.ITEMNUM, g.Key.Warehouse, g.Sum() / horizonWeeks);
        return
            from p in pegs.AsQueryable<Peg>()
            where p.DemandKind == "" && p.SupplyKind != ""
            join n in masters.AsQueryable<Name>() on p.ITEMNUM equals n.ITEMNUM into named
            from n in named.DefaultIfEmpty()
            join c in costs.AsQueryable<Cost>() on p.ITEMNUM equals c.ITEMNUM into costed
            from c in costed.DefaultIfEmpty()
            join k in kinds.AsQueryable<DemandClass>() on new { p.ITEMNUM, p.Warehouse } equals new { k.ITEMNUM, k.Warehouse } into classed
            from k in classed.DefaultIfEmpty()
            join r in rates on new { p.ITEMNUM, p.Warehouse } equals new { r.ITEMNUM, r.Warehouse } into rated
            from r in rated.DefaultIfEmpty()
            orderby p.ITEMNUM, p.Warehouse, p.AvailableDate, p.SupplyRef
            select new ExcessRow(
                p.ITEMNUM, n == null ? null : n.IDESC, p.Warehouse, p.DemandRef, p.SupplyKind, p.SupplyRef, p.AvailableDate, p.Quantity,
                c == null ? 0 : p.Quantity * (c.ISCST ?? 0), k == null ? null : k.ActivityLevel,
                r == null || r.Weekly <= 0 ? null : (double?)(p.Quantity / r.Weekly));
    }

    /// <summary>The rows of a reason (null or empty: all) in a warehouse (null: all) with a text in their number or description.</summary>
    public static IQueryable<ExcessRow> Filter(IQueryable<ExcessRow> rows, string? reason, string? warehouse, string? text)
    {
        if (!string.IsNullOrEmpty(reason)) rows = rows.Where(r => r.Reason == reason);
        if (!string.IsNullOrEmpty(warehouse)) rows = rows.Where(r => r.Warehouse == warehouse);
        if (text?.Trim().ToUpperInvariant() is { Length: > 0 } wanted)
            rows = rows.Where(r => r.ITEMNUM.ToUpper().Contains(wanted) || (r.ITEMDESC ?? "").ToUpper().Contains(wanted));
        return rows.OrderByDescending(r => r.Value).ThenBy(r => r.ITEMNUM).ThenBy(r => r.Warehouse).ThenBy(r => r.SupplyRef);
    }

    /// <summary>Each reason's rows, quantity and value, dearest first.</summary>
    public static IQueryable<ExcessTotal> Totals(IQueryable<ExcessRow> rows) =>
        from r in rows
        group r by r.Reason into g
        orderby g.Sum(r => r.Value) descending, g.Key
        select new ExcessTotal(g.Key, g.Count(), g.Sum(r => r.Quantity), g.Sum(r => r.Value));

    public void Dispose() => Frame.Dispose();
}
