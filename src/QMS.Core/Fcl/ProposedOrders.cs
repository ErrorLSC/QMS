using System.Globalization;
using Polars.CSharp.Linq;
using QMS.Core.Demand;
using QMS.Core.LeadTime;

namespace QMS.Core.Fcl;

/// <summary>
/// A row of PROPOSED_ORDERS: a PO line to place now, as <see cref="SmartOrder"/> has it, by SmartMRP
/// (<see cref="ProposedOrders.Mrp"/>) or by the consolidation (<see cref="ProposedOrders.Consolidated"/>).
/// </summary>
/// <param name="DueQty">What is due now; the rest, <paramref name="EarlyQty"/>, is due in coming weeks and comes now to fill a container.</param>
/// <param name="ShipWeekStart">The week a consolidated line is to sail in, the Monday; the vendor confirms it.</param>
/// <param name="UnitKg">A piece's gross kilograms, of a consolidated line.</param>
/// <param name="SailingKg">All that is to sail with it: its vendor's open PO lines and what is ordered in coming weeks too; with its containers and freight.</param>
/// <param name="ContainerFromKg">The least the sailing weighs for its containers to cost less than LCL; null where it has none.</param>
/// <param name="Why">A consolidated line in words.</param>
/// <param name="ReplacedBy">A line of SmartMRP's by sea whose item the consolidation orders: by what. Not to be ordered; null for the others.</param>
/// <param name="SailingContainerMix">The sailing's containers by type ("1 x 40HQ, 1 x 20GP"); null for the days kept before.</param>
public sealed record ProposedOrder(
    string ITEMNUM, string Warehouse, string VendorCode, string TransportMode, string Source, string Plan, long OrderQty, long LeadDays, DateOnly ArrivalDate,
    DateOnly? NeedDate, string InTime, double? Freight, string? OrderReason, string DemandType, string ActivityLevel, long AvailableStock, long OnOrder,
    double SafetyStock, double Forecast_within_LT, double NetRequirement, long MOQ, string? ITEMDESC, string? CXPPLC, DateOnly CalcDate, string? LeadTimeSource,
    long DueQty, long EarlyQty, DateOnly? ShipWeekStart, double? UnitKg, double? SailingKg, long? SailingContainers, double? SailingFreight, double? ContainerFromKg,
    string? Why, string? ReplacedBy, string? SailingContainerMix = null);

/// <summary>An item the consolidation orders, now or in a coming week, and how it says so.</summary>
public sealed record ConsolidatedItem(string ITEMNUM, string Warehouse, string By);

/// <summary>
/// The orders proposed to the planners, one list: SmartMRP's lines, those by sea of the consolidated items replaced by the
/// consolidation's. Both plan the same need, by another vendor's lane or in another week: side by side, it would be ordered
/// twice. What SmartMRP flies before the sea comes (its bridges) stays.
/// </summary>
/// <remarks>
/// Written by the MRP step as SmartMRP has it, and by the consolidation after it. The lines replaced stay in the table,
/// saying by what (<see cref="ProposedOrder.ReplacedBy"/>), so that nothing goes missing unseen; they may have the key of
/// the line that replaces them, so <see cref="ProposedOrder.Source"/> is in the table's.
/// </remarks>
public static class ProposedOrders
{
    public const string Name = "PROPOSED_ORDERS";

    public static readonly string[] Key = [.. MrpTable.Key, "Source"];

    /// <summary>Who proposes a line.</summary>
    public const string Mrp = "MRP", Consolidated = "Consolidation";

    /// <summary>The source, and the plan, of an order a planner placed by hand (<see cref="Decisions.ManualOrders"/>): never in the table, among its lines where planners decide.</summary>
    public const string Manual = "Manual";

    /// <summary>SmartMRP's <paramref name="orders"/>, those by sea of the items <paramref name="consolidated"/> marked as replaced.</summary>
    public static IQueryable<ProposedOrder> FromMrp(IQueryable<SmartOrder> orders, IQueryable<ConsolidatedItem> consolidated) =>
        from o in orders
        join c in consolidated on new { o.ITEMNUM, o.Warehouse } equals new { c.ITEMNUM, c.Warehouse } into ordered
        from c in ordered.DefaultIfEmpty()
        select new ProposedOrder(
            o.ITEMNUM, o.Warehouse, o.VendorCode, o.TransportMode, Mrp, o.Plan, o.OrderQty, o.LeadDays, o.ArrivalDate, o.NeedDate, o.InTime, o.Freight,
            o.OrderReason, o.DemandType, o.ActivityLevel, o.AvailableStock, o.OnOrder, o.SafetyStock, o.Forecast_within_LT, o.NetRequirement, o.MOQ,
            o.ITEMDESC, o.CXPPLC, o.CalcDate, o.LeadTimeSource, o.OrderQty, 0, null, null, null, null, null, null, null,
            c != null && o.TransportMode == TransportModes.Vessel ? c.By : null);

    /// <summary>The items of a consolidation, each with what it orders now of it, else the week it first does.</summary>
    public static List<ConsolidatedItem> Items(ConsolidationPlan plan, DateOnly asOf) =>
    [
        .. plan.Lines.GroupBy(l => (l.ITEMNUM, l.Warehouse, l.VendorCode)).Select(g =>
        {
            long now = g.Where(l => l.OrderWeek == 0).Sum(l => l.OrderQty), first = g.Min(l => l.OrderWeek);
            return new ConsolidatedItem(g.Key.ITEMNUM, g.Key.Warehouse, FormattableString.Invariant(
                $"consolidation: {(now > 0 ? $"{now} now" : $"none now, first order in the week of {WeeklyDemand.MondayOf(asOf).AddDays(7 * (int)first):yyyy-MM-dd}")}, from {g.Key.VendorCode}"));
        }),
    ];

    /// <summary>
    /// What the consolidation orders now, a line an item: its lines of order week 0 together (they sail together), what is
    /// due and what comes early.
    /// </summary>
    /// <param name="items">The consolidated items.</param>
    /// <param name="figures">Their MRP figures, by the lead time of the consolidation's lane.</param>
    /// <param name="mrp">SmartMRP's lines, which say when an item is needed.</param>
    public static List<ProposedOrder> FromConsolidation(
        ConsolidationPlan plan, IEnumerable<FclItem> items, IReadOnlyDictionary<(string, string), MrpOrder> figures, IEnumerable<SmartOrder> mrp,
        IReadOnlyDictionary<string, Lane> lanes, DateOnly asOf)
    {
        Dictionary<(string, string), DateOnly?> needs = mrp.GroupBy(o => (o.ITEMNUM, o.Warehouse)).ToDictionary(g => g.Key, g => g.Min(o => o.NeedDate));
        return
        [
            .. from l in plan.Lines
               where l.OrderWeek == 0
               group l by (l.ITEMNUM, l.Warehouse) into g
               join i in items on g.Key equals (i.ITEMNUM, i.Warehouse)
               let first = g.First()
               let figure = figures[g.Key]
               let due = g.Where(l => l.Plan == Consolidation.Due).Sum(l => l.OrderQty)
               let early = g.Where(l => l.Plan == Consolidation.Pulled).ToList()
               let arrives = asOf.AddDays((int)i.SeaLead)
               let need = needs.GetValueOrDefault(g.Key)
               orderby g.Key.ITEMNUM, g.Key.Warehouse
               select new ProposedOrder(
                   i.ITEMNUM, i.Warehouse, i.VendorCode, TransportModes.Vessel, Consolidated, early.Count > 0 ? Consolidation.Pulled : Consolidation.Due,
                   g.Sum(l => l.OrderQty), i.SeaLead, arrives, need, need == null || arrives <= need ? "Y" : "N", null, figure.OrderReason, figure.DemandType,
                   figure.ActivityLevel, figure.AvailableStock, figure.InTransitStock, figure.FinalSafetyStock, figure.Forecast_within_LT, figure.NetRequirement,
                   i.Moq, figure.ITEMDESC, figure.CXPPLC, asOf, null, due, early.Sum(l => l.OrderQty), first.ShipWeekStart, i.GrossKg, first.WeekKg,
                   first.WeekContainers, first.WeekFreight, lanes.TryGetValue(i.VendorCode, out Lane? lane) ? ContainerFrom(lane, lane.Counts(first.WeekContainerMix, first.WeekContainers)) : null,
                   Why(plan, first, due, early), null, first.WeekContainerMix),
        ];
    }

    /// <summary>
    /// The kilograms from which the last of the containers (<paramref name="counts"/> of each of the lane's types) costs less
    /// than sending what is in it by LCL: the smallest of them taken as the last; null where there are none.
    /// </summary>
    public static double? ContainerFrom(Lane lane, IReadOnlyList<int> counts)
    {
        if (lane.LclPerTon <= 0 || counts.Sum() == 0) return null;
        int last = Enumerable.Range(0, counts.Count).Where(k => counts[k] > 0).MinBy(k => lane.Containers[k].Kg);
        ContainerType c = lane.Containers[last];
        return LotSizing.Capacity(lane, counts, t => t.Kg) - c.Kg + Math.Max(c.Price - lane.LclBase, 0) / lane.LclPerTon * 1000;
    }

    /// <summary>The kilograms from which one container of the lane, its cheapest, costs less than LCL.</summary>
    public static double? ContainerFrom(Lane lane) => ContainerFrom(lane, [1, .. new int[lane.Containers.Count - 1]]);

    private static string Why(ConsolidationPlan plan, ConsolidationLine line, long due, List<ConsolidationLine> early)
    {
        DateOnly Monday(long week) => WeeklyDemand.MondayOf(line.CalcDate).AddDays(7 * (int)week);
        double open = plan.Open.Where(o => o.VendorCode == line.VendorCode && o.ShipWeekStart == line.ShipWeekStart).Sum(o => o.Kg);
        string ahead = "";
        if (early.Count > 0)
        {
            DateOnly first = Monday(early.Min(l => l.DueWeek)), last = Monday(early.Max(l => l.DueWeek));
            string weeks = first == last ? $"the week of {first:yyyy-MM-dd}" : $"the weeks of {first:yyyy-MM-dd} to {last:yyyy-MM-dd}";
            ahead = string.Create(CultureInfo.InvariantCulture, $", {early.Sum(l => l.OrderQty)} advanced (due {weeks}) to share freight costs, not due to a shortage");
        }
        string sailing = line.WeekKg is not double kg ? "" : string.Create(CultureInfo.InvariantCulture,
            $": {kg / 1000:0.0} t with {open / 1000:0.0} t already on order, {(line.WeekContainers > 0 ? line.WeekContainerMix is { Length: > 0 } mix ? mix : $"{line.WeekContainers} container{(line.WeekContainers == 1 ? "" : "s")}" : "LCL")}, {line.WeekFreight:#,0} yen");
        return string.Create(CultureInfo.InvariantCulture, $"{due} due now{ahead}; sailing in the week of {line.ShipWeekStart:yyyy-MM-dd}{sailing}");
    }
}
