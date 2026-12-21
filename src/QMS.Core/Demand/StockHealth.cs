using Polars.CSharp.Linq;
using QMS.Core.Eta;
using QMS.Core.LeadTime;

namespace QMS.Core.Demand;

/// <summary>
/// A row of STOCK_HEALTH: an item's stock (on hand and on open PO lines, as pegging takes them) against the most it
/// needs. <paramref name="MaxStock"/> is the safety stock and one replenishment cycle: the larger of the least order
/// (<paramref name="MinLot"/>) and the cycle's demand at the quantile (<see cref="MrpParams.OverstockQuantile"/>), the
/// weekly forecast <paramref name="WeeklyForecast"/> and the deviation of the weeks <paramref name="WeeklyDeviation"/>.
/// The cycle is QMS's own, a week (MRP plans every week), and, beside it, the one measured: 52 weeks over the PO orders
/// of the past year (<paramref name="OrdersPastYear"/>), 1 to <see cref="StockHealthParams.MaxCycleWeeks"/> weeks: the
/// longest where the item had none, as it was not bought for a year. Over stock is what the stock has beyond the most it needs.
/// </summary>
public sealed record StockLevel(
    string ITEMNUM, string Warehouse, double OnHand, double OnOrder, double SafetyStock, double WeeklyForecast, double WeeklyDeviation, double MinLot,
    double CycleQty, double MaxStock, double OverStock, long OrdersPastYear, double? MeasuredCycleWeeks, double? MeasuredMaxStock, double? MeasuredOverStock,
    DateOnly CalcDate);

/// <summary>How STOCK_HEALTH draws the line of the most an item needs.</summary>
public sealed record StockHealthParams
{
    /// <summary>The longest cycle measured from the PO history, in weeks.</summary>
    public double MaxCycleWeeks { get; init; } = 13;
}

/// <summary>STOCK_HEALTH: the stock of each item against the most it needs (<see cref="StockLevel"/>).</summary>
public static class StockHealth
{
    public const string Name = "STOCK_HEALTH";

    public static readonly string[] Key = ["ITEMNUM", "Warehouse"];

    private sealed record Held(string ITEMNUM, string Warehouse, double OnHand, double OnOrder);

    private sealed record Spread(string ITEMNUM, string Warehouse, double Deviation);

    private sealed record Rate(string ITEMNUM, string Warehouse, double Weekly);

    private sealed record Placed(string ITEMNUM, string Warehouse, string PONUM);

    private sealed record Count(string ITEMNUM, string Warehouse, long Orders);

    /// <summary>The stock levels as of <paramref name="asOf"/>, of the items with stock on hand or on order.</summary>
    /// <param name="pegs">The plan's pegs: their supply is the stock on hand and on open PO lines, a replaced item's in its replacement's.</param>
    /// <param name="forecast">The weeks MRP plans (the net forecast, the orders the allocation does not hold, the transfers), of which steps 1 to <paramref name="horizonWeeks"/> give the weekly rate.</param>
    /// <param name="history">The weekly demand, capped as the safety stock takes it: its deviation.</param>
    /// <param name="deliveries">The PO lines delivered, ordered on the day of their invoice less the vendor's preparing time.</param>
    /// <param name="open">The PO lines open.</param>
    public static IQueryable<StockLevel> Of(
        IQueryable<Peg> pegs, IQueryable<ItemSafety> safeties, IQueryable<ForecastWeek> forecast, IQueryable<DemandWeek> history,
        IQueryable<WarehouseOrdering> orderings, IQueryable<Delivery> deliveries, IQueryable<OpenLine> open, DateOnly asOf, int horizonWeeks,
        MrpParams? mrp = null, StockHealthParams? settings = null)
    {
        StockHealthParams p = settings ?? new();
        MrpParams m = mrp ?? new();
        double z = Normal.Quantile(m.OverstockQuantile), longest = Math.Max(p.MaxCycleWeeks, 1);
        bool useMoq = m.UseMoq, useLots = m.UseLots;
        long minMoq = Math.Max(m.MinMoq, 1);
        DateOnly yearAgo = asOf.AddDays(-364);

        IQueryable<Held> held =
            from s in pegs
            where s.SupplyKind == Pegging.OnHandSupply || s.SupplyKind == Pegging.PoLine
            group s by new { s.ITEMNUM, s.Warehouse } into g
            select new Held(
                g.Key.ITEMNUM, g.Key.Warehouse, g.Sum(s => s.SupplyKind == Pegging.OnHandSupply ? s.Quantity : 0), g.Sum(s => s.SupplyKind == Pegging.PoLine ? s.Quantity : 0));
        IQueryable<Spread> spreads =
            from w in history
            group w.Quantity by new { w.ITEMNUM, w.Warehouse } into g
            select new Spread(g.Key.ITEMNUM, g.Key.Warehouse, g.Std() ?? 0);
        IQueryable<Rate> rates =
            from f in forecast
            where f.Step >= 1 && f.Step <= horizonWeeks
            group f.Quantity ?? 0 by new { f.ITEMNUM, f.Warehouse } into g
            select new Rate(g.Key.ITEMNUM, g.Key.Warehouse, g.Sum() / horizonWeeks);
        IQueryable<Count> counts =
            from o in (
                from d in deliveries
                let entered = d.InvoiceDate.AddDays(-(int)(d.PrepareTime ?? 0))
                where entered > yearAgo && entered <= asOf
                select new Placed(d.ITEMNUM, d.Warehouse, d.PONUM))
                .Concat(open.Where(o => o.POEntryDate > yearAgo && o.POEntryDate <= asOf).Select(o => new Placed(o.ITEMNUM, o.Warehouse, o.PONUM)))
            group o.PONUM by new { o.ITEMNUM, o.Warehouse } into g
            select new Count(g.Key.ITEMNUM, g.Key.Warehouse, g.Distinct().Count());

        return
            from h in held
            where h.OnHand + h.OnOrder > 1e-9
            join s in safeties on new { h.ITEMNUM, h.Warehouse } equals new { s.ITEMNUM, s.Warehouse } into safe
            from s in safe.DefaultIfEmpty()
            join d in spreads on new { h.ITEMNUM, h.Warehouse } equals new { d.ITEMNUM, d.Warehouse } into spread
            from d in spread.DefaultIfEmpty()
            join r in rates on new { h.ITEMNUM, h.Warehouse } equals new { r.ITEMNUM, r.Warehouse } into rated
            from r in rated.DefaultIfEmpty()
            join o in orderings on new { h.ITEMNUM, h.Warehouse } equals new { o.ITEMNUM, o.Warehouse } into ordered
            from o in ordered.DefaultIfEmpty()
            join c in counts on new { h.ITEMNUM, h.Warehouse } equals new { c.ITEMNUM, c.Warehouse } into counted
            from c in counted.DefaultIfEmpty()
            let safety = s == null ? 0 : s.FinalSafetyStock
            let weekly = r == null ? 0 : r.Weekly
            let deviation = d == null ? 0 : d.Deviation
            let moq = useMoq ? Math.Max((double)(o == null ? 0 : o.MOQ ?? 0), minMoq) : 1
            let least = useLots ? Math.Max(moq, (double)(o == null ? 0 : o.WLOTS ?? 0)) : moq
            let cycle = Math.Max(least, weekly + z * deviation)
            let most = safety + cycle
            let orders = c == null ? 0 : c.Orders
            let weeks = orders == 0 ? (double?)longest : Math.Min(Math.Max(52.0 / orders, 1), longest)
            let measured = weeks == null ? (double?)null : safety + Math.Max(least, weekly * weeks.Value + z * deviation * Math.Sqrt(weeks.Value))
            // To the millionth, as the pegs: the stock is summed in parallel, and where it is just the most an item needs, its last bits
            // would make over stock of nothing in one run and not in the next.
            let stock = Math.Round((h.OnHand + h.OnOrder) * 1e6) / 1e6
            orderby h.ITEMNUM, h.Warehouse
            select new StockLevel(
                h.ITEMNUM, h.Warehouse, Math.Round(h.OnHand * 1e6) / 1e6, Math.Round(h.OnOrder * 1e6) / 1e6, safety, weekly, deviation, least, cycle, most,
                Math.Max(Math.Round((stock - most) * 1e6) / 1e6, 0), orders, weeks, measured,
                measured == null ? null : Math.Max(Math.Round((stock - measured.Value) * 1e6) / 1e6, 0), asOf);
    }
}
