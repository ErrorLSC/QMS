using Polars.CSharp.Linq;

namespace QMS.Core.Demand;

/// <summary>An item's description and vendor, from IIM.</summary>
public sealed record ItemDescription(string ITEMNUM, string? IDESC, string? IVEND, string? VNDNAM, string? CXPPLC);

/// <summary>An item's ordering rules in a warehouse, from IWI: lead time in days, safety stock set by hand, MOQ, lot size.</summary>
public sealed record WarehouseOrdering(string ITEMNUM, string Warehouse, long? WLEAD, long? WSAFE, long? MOQ, long? WLOTS);

/// <summary>An item's stock in a warehouse, from STKOH_IWI_AVAIL: available, and on order (in transit).</summary>
public sealed record Stock(string ITEMNUM, string Warehouse, double? AVAIL, double? IONOD);

/// <summary>A row of MRP_ORDERS: what to order of an item, and why.</summary>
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

    /// <summary>Whether items with nothing to order are kept.</summary>
    public bool IncludeZeroQuantity { get; init; }
}

public static class Mrp
{
    public const string Static = "Static";

    /// <summary>
    /// What to order of each item with a forecast and a safety stock: the forecast over the lead time and the safety
    /// stock, less the stock available and on order, at least the MOQ.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The lead time counts in weeks, rounded to the nearest (halves to even), one at least; a lead time beyond the
    /// forecast counts its last week again for each week more. The stock of a replaced item counts for the item that
    /// takes over its demand (see <see cref="WeeklyDemand.Of"/>); Python counted it for every replacement.
    /// </para>
    /// <para>
    /// The reason, of the first that holds: Replenish &amp; On-Demand where there is something to order and less stock
    /// available than on order; SafetyStockTopUp for a Dormant or Inactive item that needs stock but no forecast;
    /// On-Demand for one whose stock and orders are below zero; else Replenish where there is something to order. Python
    /// applied them in this order of precedence, each over the one before.
    /// </para>
    /// </remarks>
    public static IQueryable<MrpOrder> Of(
        IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, IQueryable<DemandClass> classes, IQueryable<ForecastWeek> forecast,
        IQueryable<ItemSafety> safeties, IQueryable<ItemDescription> descriptions, IQueryable<WarehouseOrdering> orderings, IQueryable<Stock> stock,
        DateOnly asOf, MrpParams? settings = null)
    {
        MrpParams p = settings ?? new();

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
            join o in orderings on new { c.ITEMNUM, c.Warehouse } equals new { o.ITEMNUM, o.Warehouse } into ordered
            from o in ordered.DefaultIfEmpty()
            join d in descriptions on c.ITEMNUM equals d.ITEMNUM into described
            from d in described.DefaultIfEmpty()
            join s in stocked on new { c.ITEMNUM, c.Warehouse } equals new { s.ITEMNUM, s.Warehouse } into held
            from s in held.DefaultIfEmpty()
            let leadDays = o == null ? 0 : o.WLEAD ?? 0
            select new
            {
                c.ITEMNUM,
                c.Warehouse,
                c.DemandType,
                c.ActivityLevel,
                LeadDays = leadDays,
                LeadWeeks = Math.Max((int)Math.Round(leadDays / 7.0), 1),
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

        var withinLead =
            from i in items
            join w in forecast on new { i.ITEMNUM, i.Warehouse } equals new { w.ITEMNUM, w.Warehouse }
            group new { Quantity = w.Quantity ?? 0, w.Step, i.LeadWeeks } by new { i.ITEMNUM, i.Warehouse } into g
            select new
            {
                g.Key.ITEMNUM,
                g.Key.Warehouse,
                Within = g.Where(w => w.Step <= w.LeadWeeks).Sum(w => w.Quantity)
                    + Math.Max(g.Max(w => w.LeadWeeks) - g.Max(w => w.Step), 0) * g.OrderBy(w => w.Step).Last().Quantity,
            };

        var needs =
            from i in items
            join w in withinLead on new { i.ITEMNUM, i.Warehouse } equals new { w.ITEMNUM, w.Warehouse }
            let net = w.Within + i.FinalSafetyStock - i.Available - i.OnOrder
            let atLeast = net > 0 ? (p.UseMoq ? Math.Max(net, Math.Max(i.Moq, p.MinMoq)) : net) : 0
            let lotted = p.UseLots && atLeast > 0
                ? (p.RoundUpToLots ? Math.Ceiling(atLeast / i.Lots) : Math.Round(atLeast / i.Lots)) * i.Lots
                : atLeast
            select new { i, w.Within, Net = net, Quantity = (long)Math.Round(lotted) };

        return
            from n in needs
            where p.IncludeZeroQuantity || n.Quantity > 0
            let idle = n.i.ActivityLevel == "Dormant" || n.i.ActivityLevel == "Inactive"
            orderby n.i.Warehouse, n.i.ITEMNUM
            select new MrpOrder(
                n.i.Warehouse,
                n.i.ITEMNUM,
                n.i.Moq,
                "Default",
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
                Static,
                n.Quantity > 0 && n.i.Available < n.i.OnOrder ? "Replenish & On-Demand"
                    : idle && n.Net > 0 && n.Within < 1e-5 ? "SafetyStockTopUp"
                    : idle && n.i.Available + n.i.OnOrder < 0 ? "On-Demand"
                    : n.Quantity > 0 ? "Replenish"
                    : null,
                asOf);
    }
}
