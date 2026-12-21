using Polars.CSharp.Linq;
using QMS.Core.LeadTime;

namespace QMS.Core.Demand;

/// <summary>An item's description and vendor, from IIM.</summary>
public sealed record ItemDescription(string ITEMNUM, string? IDESC, string? IVEND, string? VNDNAM, string? CXPPLC);

/// <summary>An item's ordering rules in a warehouse, from IWI: lead time in days, safety stock set by hand, MOQ, lot size.</summary>
public sealed record WarehouseOrdering(string ITEMNUM, string Warehouse, long? WLEAD, long? WSAFE, long? MOQ, long? WLOTS);

/// <summary>An item's stock in a warehouse, from STKOH_IWI_AVAIL: available, and on order (in transit).</summary>
public sealed record Stock(string ITEMNUM, string Warehouse, double? AVAIL, double? IONOD);

/// <summary>An item's MRP figures: what to order of it, and why. Python wrote them to MRP_ORDERS.</summary>
public sealed record MrpOrder(
    string Warehouse, string ITEMNUM, long MOQ, string TransportMode, long WLEAD, double? ManualSafetyStock, string? CXPPLC, string? ITEMDESC,
    string? IVEND, string? VNDNAM, long AvailableStock, long InTransitStock, string DemandType, string ActivityLevel, double? RecommendedServiceLevel,
    double Forecast_within_LT, double DynamicSafetyStock, double FinalSafetyStock, double NetRequirement, long RecommendedQty, string Algorithm,
    string? OrderReason, DateOnly CalcDate);

/// <summary>The settings of the MRP, by default those of forecast_params.yaml.</summary>
public sealed record MrpParams
{
    /// <summary>Whether an order is at least the item's MOQ, and <see cref="MinMoq"/>.</summary>
    public bool UseMoq { get; init; } = true;

    public int MinMoq { get; init; } = 1;

    /// <summary>Whether an order is a multiple of the lot size: the nearest, or the next with <see cref="RoundUpToLots"/>.</summary>
    public bool UseLots { get; init; }

    public bool RoundUpToLots { get; init; }

    /// <summary>
    /// Whether a requirement in fractions of a piece is ordered up to the whole one: goods sold by the metre or the litre
    /// are no use short. Otherwise to the nearest piece, halves to even, as Python did.
    /// </summary>
    public bool RoundUpPieces { get; init; } = true;

    /// <summary>
    /// The share of the safety stock a bridge flies the stock up to before the sea comes: 1 the whole safety stock, 0 only
    /// to keep the stock from running out. The safety stock still tells when an item is needed and how much it orders.
    /// </summary>
    public double BridgeTo { get; init; } = 1;

    /// <summary>The quantile of a replenishment cycle's demand the stock may cover before it is over stock (STOCK_HEALTH).</summary>
    public double OverstockQuantile { get; init; } = 0.9;
}

/// <summary>The weeks of an item's lead time.</summary>
internal sealed record LeadWindow(string ITEMNUM, string Warehouse, int Weeks);

/// <summary>An item's forecast over its lead time.</summary>
internal sealed record LeadDemand(string ITEMNUM, string Warehouse, double Within);

/// <summary>The lead time an item is planned by, in days and in the weeks the forecast counts, and the mode.</summary>
internal sealed record OrderLead(string ITEMNUM, string Warehouse, long Days, int Weeks, string TransportMode);

public static class Mrp
{
    /// <summary>
    /// What MRP orders for a <paramref name="net"/> requirement: nothing where there is none; else at least the MOQ (and
    /// <see cref="MrpParams.MinMoq"/>) where <see cref="MrpParams.UseMoq"/>, a multiple of the lot size where
    /// <see cref="MrpParams.UseLots"/> (the nearest, or the next with <see cref="MrpParams.RoundUpToLots"/>), to a whole
    /// piece (up with <see cref="MrpParams.RoundUpPieces"/>, past a float's dust: <see cref="PieceDust"/>). The same as
    /// <see cref="Orders"/> computes in its query, for the weeks projected ahead.
    /// </summary>
    public static long Quantity(double net, long moq, long lots, MrpParams? settings = null)
    {
        MrpParams p = settings ?? new();
        moq = moq < 1 ? 1 : moq;
        lots = lots < 1 ? 1 : lots;
        double atLeast = net > 0 ? (p.UseMoq ? Math.Max(net, Math.Max(moq, p.MinMoq)) : net) : 0;
        double lotted = p.UseLots && atLeast > 0 ? (p.RoundUpToLots ? Math.Ceiling(atLeast / lots) : Math.Round(atLeast / lots)) * lots : atLeast;
        return p.RoundUpPieces ? (long)Math.Ceiling(lotted - PieceDust) : (long)Math.Round(lotted);
    }

    /// <summary>What a requirement may be over a whole piece by the sums of floats and still be that piece.</summary>
    public const double PieceDust = 1e-9;

    /// <summary>
    /// What to order of each item planned by <paramref name="leads"/>: the forecast over the lead time and the safety
    /// stock, less the stock available and on order, at least the MOQ; every classified item with a safety stock and a
    /// lead, with nothing to order too.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The lead time counts in whole weeks begun, one at least, as in the safety stock (Python rounded to the nearest,
    /// halves to even); a lead time beyond the forecast counts its last week again for each week more. The stock of a
    /// replaced item counts for the item that takes over its demand (see <see cref="WeeklyDemand.Of"/>); Python counted it
    /// for every replacement.
    /// </para>
    /// <para>
    /// The reason tells the buyer why. Of a Dormant or Inactive item, the long tail that waits quietly for a sudden
    /// order: On-Demand where customers' orders exceed the stock and what is on order (available and on order below
    /// zero); SafetyStockTopUp where it needs stock but has no forecast. Of any item with something to order otherwise:
    /// Replenish &amp; On-Demand where customers' orders wait (available below zero), else Replenish.
    /// </para>
    /// <para>
    /// Python's item-by-item calculation gave the idle items' reasons so. Both its calculations took Replenish &amp;
    /// On-Demand where less was available than on order, a slip for below zero, and the vectorized one, which ran, let it
    /// override the others.
    /// </para>
    /// </remarks>
    internal static IQueryable<MrpOrder> Orders(
        IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, IQueryable<DemandClass> classes, IQueryable<ForecastWeek> forecast,
        IQueryable<ItemSafety> safeties, IQueryable<ItemDescription> descriptions, IQueryable<WarehouseOrdering> orderings, IQueryable<Stock> stock,
        IQueryable<OrderLead> leads, string algorithm, DateOnly asOf, MrpParams? settings)
    {
        MrpParams p = settings ?? new();
        bool roundUp = p.RoundUpPieces;

        var successors = WeeklyDemand.Successors(lines, replacements, asOf);
        var stocked =
            from s in stock
            join r in successors on new { s.ITEMNUM, s.Warehouse } equals new { ITEMNUM = r.ITEMNUM_PARENT, r.Warehouse } into taken
            from r in taken.DefaultIfEmpty()
            group s by new { ITEMNUM = r == null ? s.ITEMNUM : r.Successor, s.Warehouse } into g
            select new { g.Key.ITEMNUM, g.Key.Warehouse, Available = g.Sum(s => s.AVAIL ?? 0), OnOrder = g.Sum(s => s.IONOD ?? 0) };

        var items =
            from c in classes
            join f in safeties on new { c.ITEMNUM, c.Warehouse } equals new { f.ITEMNUM, f.Warehouse }
            join l in leads on new { c.ITEMNUM, c.Warehouse } equals new { l.ITEMNUM, l.Warehouse }
            join o in orderings on new { c.ITEMNUM, c.Warehouse } equals new { o.ITEMNUM, o.Warehouse } into ordered
            from o in ordered.DefaultIfEmpty()
            join d in descriptions on c.ITEMNUM equals d.ITEMNUM into described
            from d in described.DefaultIfEmpty()
            join s in stocked on new { c.ITEMNUM, c.Warehouse } equals new { s.ITEMNUM, s.Warehouse } into held
            from s in held.DefaultIfEmpty()
            select new
            {
                c.ITEMNUM,
                c.Warehouse,
                c.DemandType,
                c.ActivityLevel,
                LeadDays = l.Days,
                LeadWeeks = l.Weeks,
                l.TransportMode,
                Moq = o == null || (o.MOQ ?? 0) == 0 ? 1 : o.MOQ ?? 1,
                Lots = o == null || (o.WLOTS ?? 0) == 0 ? 1 : o.WLOTS ?? 1,
                Manual = o == null ? null : (double?)o.WSAFE, // null without IWI, as Python read it
                IDESC = d == null ? null : d.IDESC,
                IVEND = d == null ? null : d.IVEND,
                VNDNAM = d == null ? null : d.VNDNAM,
                CXPPLC = d == null ? null : d.CXPPLC,
                Available = s == null ? 0 : s.Available,
                OnOrder = s == null ? 0 : s.OnOrder,
                f.RecommendedServiceLevel,
                f.DynamicSafetyStock,
                f.FinalSafetyStock,
            };

        IQueryable<LeadDemand> withinLead = OverLead(forecast, items.Select(i => new LeadWindow(i.ITEMNUM, i.Warehouse, i.LeadWeeks)));

        var needs =
            from i in items
            join w in withinLead on new { i.ITEMNUM, i.Warehouse } equals new { w.ITEMNUM, w.Warehouse }
            let net = w.Within + i.FinalSafetyStock - i.Available - i.OnOrder
            let atLeast = net > 0 ? (p.UseMoq ? Math.Max(net, Math.Max(i.Moq, p.MinMoq)) : net) : 0
            let lotted = p.UseLots && atLeast > 0
                ? (p.RoundUpToLots ? Math.Ceiling(atLeast / i.Lots) : Math.Round(atLeast / i.Lots)) * i.Lots
                : atLeast
            select new { i, w.Within, Net = net, Quantity = roundUp ? (long)Math.Ceiling(lotted - PieceDust) : (long)Math.Round(lotted) };

        return
            from n in needs
            let idle = n.i.ActivityLevel == "Dormant" || n.i.ActivityLevel == "Inactive"
            orderby n.i.Warehouse, n.i.ITEMNUM
            select new MrpOrder(
                n.i.Warehouse,
                n.i.ITEMNUM,
                n.i.Moq,
                n.i.TransportMode,
                n.i.LeadDays,
                n.i.Manual,
                n.i.CXPPLC,
                n.i.IDESC,
                n.i.IVEND,
                n.i.VNDNAM,
                (long)n.i.Available,
                (long)n.i.OnOrder,
                n.i.DemandType,
                n.i.ActivityLevel,
                n.i.RecommendedServiceLevel,
                n.Within,
                n.i.DynamicSafetyStock,
                n.i.FinalSafetyStock,
                n.Net,
                n.Quantity,
                algorithm,
                idle && n.i.Available + n.i.OnOrder < 0 ? "On-Demand"
                    : idle && n.Net > 0 && n.Within < 1e-5 ? "SafetyStockTopUp"
                    : n.Quantity > 0 && n.i.Available < 0 ? "Replenish & On-Demand"
                    : n.Quantity > 0 ? "Replenish"
                    : null,
                asOf);
    }

    /// <summary>The weeks at the end of the forecast whose mean stands for each week beyond it (<see cref="OverLead"/>).</summary>
    public const int TailWeeks = 4;

    /// <summary>
    /// The forecast over each item's lead time: its weeks up to the lead weeks, and beyond the forecast, for each week more,
    /// the mean of its last <see cref="TailWeeks"/> weeks. Not the last week alone: the forecast is the one net of the
    /// orders known, and an order due in the last week would stand for every week after it. An item without a forecast has none.
    /// </summary>
    internal static IQueryable<LeadDemand> OverLead(IQueryable<ForecastWeek> forecast, IQueryable<LeadWindow> windows) =>
        from x in (
            from i in windows
            join w in forecast on new { i.ITEMNUM, i.Warehouse } equals new { w.ITEMNUM, w.Warehouse }
            select new { i.ITEMNUM, i.Warehouse, Quantity = w.Quantity ?? 0, w.Step, i.Weeks, Last = w.Step.Max().Over(new { i.ITEMNUM, i.Warehouse }) })
        group x by new { x.ITEMNUM, x.Warehouse } into g
        select new LeadDemand(
            g.Key.ITEMNUM,
            g.Key.Warehouse,
            g.Where(w => w.Step <= w.Weeks).Sum(w => w.Quantity)
                + Math.Max(g.Max(w => w.Weeks) - g.Max(w => w.Step), 0) * g.Where(w => w.Step > w.Last - TailWeeks).Average(w => w.Quantity));
}
