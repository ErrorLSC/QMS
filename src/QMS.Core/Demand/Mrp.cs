using Polars.CSharp.Linq;
using QMS.Core.LeadTime;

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

/// <summary>The lead time an item is ordered with, in days and in the weeks the forecast counts, and the mode.</summary>
/// <summary>The weeks of an item's lead time.</summary>
internal sealed record LeadWindow(string ITEMNUM, string Warehouse, int Weeks);

/// <summary>An item's forecast over its lead time.</summary>
internal sealed record LeadDemand(string ITEMNUM, string Warehouse, double Within);

internal sealed record OrderLead(string ITEMNUM, string Warehouse, long Days, int Weeks, string TransportMode);

public static class Mrp
{
    public const string Static = "Static", Dynamic = "Dynamic";

    /// <summary>
    /// What to order of each item with a forecast and a safety stock: the forecast over the lead time and the safety
    /// stock, less the stock available and on order, at least the MOQ.
    /// </summary>
    /// <remarks>
    /// <para>
    /// The lead time counts in whole weeks begun, one at least, as in the safety stock (Python rounded to the nearest,
    /// halves to even); a lead time beyond the forecast counts its last week again for each week more. The stock of a replaced item counts for the item that
    /// takes over its demand (see <see cref="WeeklyDemand.Of"/>); Python counted it for every replacement.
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
    public static IQueryable<MrpOrder> Of(
        IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, IQueryable<DemandClass> classes, IQueryable<ForecastWeek> forecast,
        IQueryable<ItemSafety> safeties, IQueryable<ItemDescription> descriptions, IQueryable<WarehouseOrdering> orderings, IQueryable<Stock> stock,
        DateOnly asOf, MrpParams? settings = null)
    {
        IQueryable<OrderLead> leads =
            from c in classes
            join o in orderings on new { c.ITEMNUM, c.Warehouse } equals new { o.ITEMNUM, o.Warehouse } into ordered
            from o in ordered.DefaultIfEmpty()
            let days = o == null ? 0 : o.WLEAD ?? 0
            select new OrderLead(c.ITEMNUM, c.Warehouse, days, (int)Math.Max(Math.Ceiling(days / 7.0), 1), "Default");

        return Orders(lines, replacements, classes, forecast, safeties, descriptions, orderings, stock, leads, Static, asOf, settings);
    }

    /// <summary>
    /// The orders as <see cref="Of"/> computes them, with the lead time an item takes from its main vendor (IIM's) by the
    /// mode it came by most (<see cref="SmartLeadTime.Q60LeadTime"/>, in whole days), and of no other item.
    /// </summary>
    /// <remarks>
    /// Of the vendor's modes, the one of the least rank in <paramref name="preferences"/> (none ranks last); on a tie, as
    /// old preference rows that Python never deleted made them, the latest updated, then by name: Python took the first in
    /// the table's order. Preferences written as a snapshot (<see cref="LeadTimeTables"/>) have no ties.
    /// The lead time counts in whole weeks begun, one at least, as for the static orders (Python rounded down); an item of
    /// 0 days has none.
    /// </remarks>
    public static IQueryable<MrpOrder> WithSmartLeadTimes(
        IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, IQueryable<DemandClass> classes, IQueryable<ForecastWeek> forecast,
        IQueryable<ItemSafety> safeties, IQueryable<ItemDescription> descriptions, IQueryable<WarehouseOrdering> orderings, IQueryable<Stock> stock,
        IQueryable<SmartLeadTime> smart, IQueryable<TransportPreference> preferences, DateOnly asOf, MrpParams? settings = null)
    {
        var candidates =
            from t in smart
            join d in descriptions on t.ITEMNUM equals d.ITEMNUM
            where t.VendorCode == d.IVEND
            join f in preferences on new { t.ITEMNUM, t.Warehouse, t.VendorCode, t.TransportMode } equals new { f.ITEMNUM, f.Warehouse, f.VendorCode, f.TransportMode } into ranked
            from f in ranked.DefaultIfEmpty()
            select new
            {
                t.ITEMNUM,
                t.Warehouse,
                t.TransportMode,
                Days = (long)(t.Q60LeadTime ?? 0),
                Rank = f == null ? 9999 : f.Rank,
                Updated = f == null ? DateOnly.MinValue : f.LastUpdated,
            };

        IQueryable<OrderLead> leads =
            from c in candidates
            group c by new { c.ITEMNUM, c.Warehouse } into g
            let first = g.OrderBy(x => x.Rank).ThenByDescending(x => x.Updated).ThenBy(x => x.TransportMode).First()
            where first.Days > 0
            select new OrderLead(g.Key.ITEMNUM, g.Key.Warehouse, first.Days, (int)Math.Max(Math.Ceiling(first.Days / 7.0), 1), first.TransportMode);

        return Orders(lines, replacements, classes, forecast, safeties, descriptions, orderings, stock, leads, Dynamic, asOf, settings);
    }

    private static IQueryable<MrpOrder> Orders(
        IQueryable<DemandLine> lines, IQueryable<Replacement> replacements, IQueryable<DemandClass> classes, IQueryable<ForecastWeek> forecast,
        IQueryable<ItemSafety> safeties, IQueryable<ItemDescription> descriptions, IQueryable<WarehouseOrdering> orderings, IQueryable<Stock> stock,
        IQueryable<OrderLead> leads, string algorithm, DateOnly asOf, MrpParams? settings)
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

    /// <summary>
    /// The forecast over each item's lead time: its weeks up to the lead weeks, and beyond the forecast its last week
    /// again for each week more. An item without a forecast has none.
    /// </summary>
    internal static IQueryable<LeadDemand> OverLead(IQueryable<ForecastWeek> forecast, IQueryable<LeadWindow> windows) =>
        from i in windows
        join w in forecast on new { i.ITEMNUM, i.Warehouse } equals new { w.ITEMNUM, w.Warehouse }
        group new { Quantity = w.Quantity ?? 0, w.Step, i.Weeks } by new { i.ITEMNUM, i.Warehouse } into g
        select new LeadDemand(
            g.Key.ITEMNUM,
            g.Key.Warehouse,
            g.Where(w => w.Step <= w.Weeks).Sum(w => w.Quantity) + Math.Max(g.Max(w => w.Weeks) - g.Max(w => w.Step), 0) * g.OrderBy(w => w.Step).Last().Quantity);
}
