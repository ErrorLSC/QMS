using Polars.CSharp;
using Polars.CSharp.Linq;

namespace QMS.Core.LeadTime;

/// <summary>
/// A row of ITEM_DELIVERY_BEHAVIOR_STATS: how a vendor delivers an item's PO lines, by a mode, to a warehouse. A PO line
/// is split when it came in batches invoiced on more than one day.
/// </summary>
public sealed record DeliveryBehavior(
    string VendorCode, string TransportMode, string Warehouse, string ITEMNUM, long TotalPOs, double SplitPO_Rate, double AvgBatchCount_SplitPOs,
    double TypicalSingleBatchQty, double MaxSingleBatchQty, double AvgSpreadDays_SplitPOs, double AvgIntervalBetweenBatches, double AvgTailQtyRate,
    DateOnly LastUpdated);

/// <summary>
/// A row of ITEM_BATCH_PROFILE: the batches to expect of a PO line, for ETAs. Batch-prone (Y) where more than half the lines
/// are split, into two batches or more, over a week or more.
/// </summary>
public sealed record BatchProfile(
    string VendorCode, string TransportMode, string Warehouse, string ITEMNUM, string IsBatchProne, double BatchTriggerQty, long PredictedBatchCount,
    double PredictedBatchQty, double PredictedBatchIntervalDays, double PredictedTailQtyRate, DateOnly LastUpdated);

public static class DeliveryBehaviors
{
    /// <summary>
    /// How each vendor delivered each item's closed PO lines (a line's number before a dash) up to <paramref name="asOf"/>,
    /// by the mode its first delivery came by: a batch is what was received of a line on one invoice day.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Deliveries are put down to their mode as for the preferences, from all deliveries; couriers count as air. A line's
    /// first delivery is that of its lowest line number (as text), invoiced and delivered first.
    /// </para>
    /// <para>
    /// Per line: its batches, their total, largest and mean, the share of the last, and the days from the first to the
    /// last and between two. Per item: the lines, the share split, the mean batches of those split (1 if none), the mean
    /// batch (all received over all batches), the 90th percentile of the lines' largest (linear), the mean days of those
    /// spread and between batches of those split (0 if none), and the mean share of the last batch of those split (1 if
    /// none: an unsplit line is all last batch).
    /// </para>
    /// <para>
    /// Python took the mean of the lines' mean batches, each line counting alike, and the last batch's share over all
    /// lines, which the unsplit ones, the most, pulled to 1.
    /// </para>
    /// <para>
    /// Open lines are left out: their batches so far are not all they will be, and would count a split line as one
    /// that came whole (47 lines against 5524 on the warehouse's last day). Python also took in the lines still in
    /// transit and gave them virtual line numbers, then kept closed lines only, which they never are.
    /// </para>
    /// </remarks>
    public static IQueryable<DeliveryBehavior> Of(IQueryable<Delivery> deliveries, IQueryable<TransportStats> stats, DateOnly asOf)
    {
        IQueryable<Delivery> delivered = deliveries.Where(d => d.ActualDeliveryDate <= asOf);

        var closed =
            from d in delivered
            where d.IsClosed == "Y"
            join c in TransportModes.AsFlown(delivered, stats) on d.PONUM + "|" + d.POLINE equals c.Key
            let line = d.POLINE.Trim()
            select new
            {
                d.PONUM,
                Base = line.Split('-')[0],
                Order = d.POLINE + "|" + d.InvoiceDate.ToString("yyyy-MM-dd") + "|" + d.ActualDeliveryDate.ToString("yyyy-MM-dd"),
                d.VendorCode,
                c.TransportMode,
                d.Warehouse,
                d.ITEMNUM,
                d.InvoiceDate,
                Quantity = d.ReceivedQty ?? 0,
            };

        var firsts =
            from c in closed
            where c.Order == c.Order.Min().Over(new { c.PONUM, c.Base })
            select new { c.PONUM, c.Base, c.VendorCode, c.TransportMode, c.Warehouse, c.ITEMNUM };

        var batches =
            from c in closed
            group c.Quantity by new { c.PONUM, c.Base, c.InvoiceDate } into g
            select new { g.Key.PONUM, g.Key.Base, g.Key.InvoiceDate, Quantity = g.Sum() };

        var lines =
            from b in batches
            group b by new { b.PONUM, b.Base } into g
            let count = g.Count()
            let total = g.Sum(b => b.Quantity)
            let spread = count > 1 ? g.Max(b => b.InvoiceDate).DayNumber - g.Min(b => b.InvoiceDate).DayNumber : 0
            select new
            {
                g.Key.PONUM,
                g.Key.Base,
                Batches = count,
                Largest = g.Max(b => b.Quantity),
                Total = total,
                LastShare = total > 0 ? g.OrderBy(b => b.InvoiceDate).Last().Quantity / total : 0,
                Spread = spread,
                Interval = count > 1 ? (double)spread / (count - 1) : 0,
            };

        return
            from l in lines
            join f in firsts on new { l.PONUM, l.Base } equals new { f.PONUM, f.Base }
            group l by new { f.VendorCode, f.TransportMode, f.Warehouse, f.ITEMNUM } into g
            orderby g.Key.VendorCode, g.Key.TransportMode, g.Key.Warehouse, g.Key.ITEMNUM
            select new DeliveryBehavior(
                g.Key.VendorCode,
                g.Key.TransportMode,
                g.Key.Warehouse,
                g.Key.ITEMNUM,
                g.Count(),
                g.Average(l => l.Batches > 1 ? 1.0 : 0.0),
                g.Where(l => l.Batches > 1).Average(l => (double?)l.Batches) ?? 1,
                g.Sum(l => l.Total) / g.Sum(l => l.Batches),
                g.Select(l => l.Largest).Quantile(0.9, QuantileMethod.Linear) ?? 0,
                g.Where(l => l.Spread > 0).Average(l => (double?)l.Spread) ?? 0,
                g.Where(l => l.Interval > 0).Average(l => (double?)l.Interval) ?? 0,
                g.Where(l => l.Batches > 1).Average(l => (double?)l.LastShare) ?? 1,
                asOf);
    }

    /// <summary>The batches to expect of each item's PO lines, from its delivery behavior.</summary>
    public static IQueryable<BatchProfile> Profiles(IQueryable<DeliveryBehavior> behaviors, DateOnly asOf) =>
        from b in behaviors
        select new BatchProfile(
            b.VendorCode,
            b.TransportMode,
            b.Warehouse,
            b.ITEMNUM,
            b.SplitPO_Rate > 0.5 && b.AvgBatchCount_SplitPOs >= 2 && b.AvgSpreadDays_SplitPOs >= 7 ? "Y" : "N",
            b.MaxSingleBatchQty,
            (long)Math.Ceiling(b.AvgBatchCount_SplitPOs),
            b.TypicalSingleBatchQty,
            b.AvgIntervalBetweenBatches,
            b.AvgTailQtyRate,
            asOf);
}
